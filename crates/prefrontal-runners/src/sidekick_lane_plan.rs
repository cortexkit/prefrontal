//! The fetch plan a sidekick session sends on its first turn.
//!
//! Broca refuses inline tool declarations on a scoped session: tools there must
//! come from a fetch plan, because each provider is fetched with a per-call
//! preset. The plan is the reader-session composition masons and pinned readers
//! already use, plus the lane's legacy submit on older runners and, when the
//! lane allows them, search tools. A built-in review needs no tools, but can
//! carry its system text in a plan so the apps can read the transcript.

use crate::op_error::ManagerOpError;
use std::collections::BTreeSet;
use std::path::Path;

use cortexkit_role_llm_runner::delivery_order::Template;
use cortexkit_role_tool_provider::catalog::{
    composition_digest, schema_digest, CatalogAnswer, CatalogRequest, CatalogTool,
};
use serde_json::{json, Map, Value};

use crate::fetch_plan::plan::{
    build_plan, session_spec, worker_role_item, ComposedTool, FetchPlan, Manifests, PlanError,
    PlanItem, PlanSpec, RunnerCapabilities, SessionKind, ToolItem, AFT_PROVIDER, CORE_PROVIDER,
    DIRECT_WEB_SEARCH,
};
use crate::fetch_plan::preflight::{
    catalog_claims_tool_provider, manifest_from_answer, PreflightPort, Preflighter,
};
use crate::fetch_plan::production::{add_allowed_modules, ComposeError};
use crate::sidekick::lanes::{Lane, READ_TOOLS};

pub mod catalog;

/// Plan param naming which lane `submit` core serves for this session.
pub const SUBMIT_PARAM: &str = "submit";
/// Plan param asking core to serve `web_search` itself, so the call still
/// passes through core's paid-search allowance.
pub const RELAY_WEB_SEARCH_PARAM: &str = "relay_web_search";

/// What a planned session's catalog fetch must answer with. Frozen when the
/// plan is built, so Broca's later fetch sees the same tools the composition
/// named.
#[derive(Debug, Clone)]
pub struct LanePlanFetch {
    pub role: String,
    pub core_params: Map<String, Value>,
    pub catalog_tools: Vec<Value>,
    pub role_text: String,
    pub role_source: Value,
    pub program_tools: Option<Vec<crate::run_catalog::FrozenTool>>,
}

/// A composed lane plan and the catalog answer its core fetch returns.
#[derive(Debug, Clone)]
pub struct ComposedLane {
    pub plan: FetchPlan,
    pub fetch: LanePlanFetch,
}

/// A lane plan whose tools and texts are final. It can still get the hooks of
/// modules before it is built.
#[derive(Debug, Clone)]
pub struct LaneDraft {
    spec: PlanSpec,
    fetch: LanePlanFetch,
}

impl LaneDraft {
    /// Add the hooks of the modules that the person allowed. They treat every
    /// lane as a worker, whatever preset its tools have. Waits until `deadline`
    /// for a module that chats wait for, then refuses the plan.
    pub async fn add_allowed_modules<P: PreflightPort>(
        &mut self,
        preflighter: &Preflighter<P>,
        modules: &[Value],
        root: &Path,
        deadline: tokio::time::Instant,
    ) -> Result<(), ComposeError> {
        add_allowed_modules(
            preflighter,
            modules,
            root,
            SessionKind::Worker,
            &mut self.spec,
            true,
            deadline,
        )
        .await
    }

    pub fn build(self) -> Result<ComposedLane, PlanError> {
        // No facts: the only system-text provider is core, which does not declare system-text-facts/v1.
        let plan = build_plan(&self.spec)?;
        Ok(ComposedLane {
            plan,
            fetch: self.fetch,
        })
    }
}

/// Repository read tools from a daemon catalog, limited to the names a lane
/// already declares inline. Capability tags come from that catalog when it
/// states them.
pub fn aft_tools_from_modules(modules: &[Value]) -> Result<(String, Vec<ComposedTool>), String> {
    let selected = select_reader_tools(modules)
        .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let mut provider = None;
    let mut tools = Vec::new();
    for tool in &selected {
        let Some(name) = tool["name"].as_str() else {
            continue;
        };
        if !READ_TOOLS.contains(&name) {
            continue;
        }
        let module = tool["module"].as_str().unwrap_or(AFT_PROVIDER);
        provider.get_or_insert_with(|| module.to_owned());
        tools.push(ComposedTool {
            name: name.to_owned(),
            capabilities: tags_of(modules, module, name),
        });
    }
    if tools.is_empty() {
        return Err("no tool provider serves file reading".into());
    }
    Ok((provider.unwrap_or_else(|| AFT_PROVIDER.to_owned()), tools))
}

/// A program may use only the repository reads and core reads in the final
/// composition. Search relays, submit and codemode itself stay direct tools.
pub fn freeze_program_tools(
    composed: &mut ComposedLane,
    repository: &str,
    repository_tools: &[Value],
) -> Result<(), String> {
    use crate::run_catalog::FrozenTool;
    let providers = composed.plan.value["composition"]["providers"]
        .as_array()
        .expect("a lane plan has a provider composition");
    if !composed
        .plan
        .tool_names
        .iter()
        .any(|name| name == "codemode")
    {
        return Ok(());
    }
    let mut tools = Vec::new();
    for item in providers {
        let provider = item["provider"]
            .as_str()
            .expect("a composed provider has a name");
        let (names, catalog): (&[&str], &[Value]) = if provider == repository {
            (&READ_TOOLS, repository_tools)
        } else if provider == CORE_PROVIDER {
            (
                &crate::forwarding_provider::reader_tools::NAMES,
                &composed.fetch.catalog_tools,
            )
        } else {
            continue;
        };
        for tool in item["tools"]
            .as_array()
            .expect("a composed provider has tools")
        {
            let name = tool["name"].as_str().expect("a composed tool has a name");
            if names.contains(&name) {
                let definition = catalog
                    .iter()
                    .find(|definition| definition["name"] == name)
                    .ok_or_else(|| format!("{provider}: no frozen definition for {name}"))?;
                tools.push(FrozenTool::new(name, provider, definition.clone()));
            }
        }
    }
    tools.sort_unstable_by(|a, b| a.entry.tool.cmp(&b.entry.tool));
    composed.fetch.program_tools = Some(tools);
    Ok(())
}

/// Preflight each external item with the same parameter-free request as its plan.
pub async fn provider_items<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    search: bool,
    codemode: Option<&Value>,
    optional: bool,
) -> Result<(Vec<ToolItem>, Option<ToolItem>), String> {
    let search = if search {
        code_search_items(preflighter, modules, cwd, optional).await?
    } else {
        Vec::new()
    };
    let codemode = match codemode {
        Some(declaration) => {
            codemode_item(preflighter, modules, declaration, cwd, optional).await?
        }
        None => None,
    };
    Ok((search, codemode))
}

/// Explore sessions relay web search through core; only public code search is
/// fetched directly from its provider.
async fn code_search_items<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    optional: bool,
) -> Result<Vec<ToolItem>, String> {
    use crate::fetch_plan::capability::PUBLIC_CODE_SEARCH;
    let mut items = Vec::new();
    let mut seen = BTreeSet::new();
    for entry in modules {
        let Some(module) = entry["module_id"].as_str() else {
            continue;
        };
        if prefrontal_core::is_self(&module)
            || !catalog_claims_tool_provider(modules, module)
            || !seen.insert(module)
        {
            continue;
        }
        // Asking a provider opens a route to it, so skip one whose tools in the daemon's
        // catalog carry other tags. They needn't carry any (Plexus's don't); then only the
        // provider's own description says whether it serves a code search.
        let tags: Vec<_> = module_tools(entry)
            .flat_map(|tool| string_tags(&tool["capabilities"]))
            .collect();
        if !tags.is_empty() && !tags.iter().any(|tag| tag == PUBLIC_CODE_SEARCH) {
            continue;
        }
        let serves = preflighter.discover(modules, module, cwd).await == Ok(true)
            && preflighter
                .role_capabilities(module)
                .iter()
                .any(|tag| tag == PUBLIC_CODE_SEARCH);
        if !serves {
            continue;
        }
        // Public search supplements repository reading. As in shared search
        // discovery, a failed candidate is omitted, not a failed reader plan.
        if let Ok(Some(item)) = capability_item(
            preflighter,
            modules,
            module,
            cwd,
            PUBLIC_CODE_SEARCH,
            optional,
        )
        .await
        {
            items.push(item);
        }
    }
    Ok(items)
}

async fn codemode_item<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    declaration: &Value,
    cwd: &Path,
    optional: bool,
) -> Result<Option<ToolItem>, String> {
    let Some(module) = declaration["module"].as_str().filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    capability_item(
        preflighter,
        modules,
        module,
        cwd,
        crate::persona::tool_gate::CODEMODE_CAPABILITY,
        optional,
    )
    .await
}

async fn capability_item<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    cwd: &Path,
    capability: &str,
    optional: bool,
) -> Result<Option<ToolItem>, String> {
    if !preflighter
        .discover(modules, module, cwd)
        .await
        .map_err(|e| e.to_string())?
    {
        return Ok(None);
    }
    let role = SessionKind::Reader.role_preset();
    let Some((manifest, preset)) = preflighter
        .direct_catalog(module, cwd, role, false)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    if manifest.tools.is_empty() {
        preflighter.log_provider_skip(
            module,
            "direct_catalog_empty",
            role,
            "the provider listed no tools for this session's preset; its tools are left out of the plan",
        );
        return Ok(None);
    }
    if manifest.catalog_tools.iter().any(|tool| {
        !crate::fetch_plan::preflight::catalog_tool_matches_capabilities(tool, &[capability])
    }) {
        preflighter.log_provider_skip(module, "direct_catalog_extra_tools", role,
            "the provider's catalog for this session holds tools beyond the ones asked for; prefrontal leaves the provider out of the plan rather than give the agent extra tools");
        return Ok(None);
    }
    let mut item = PlanItem::new(module, role, json!({}));
    item.preset = preset;
    if optional {
        item = item.optional();
    }
    Ok(Some(ToolItem {
        item,
        tools: manifest.tools,
    }))
}

/// Whether any module advertises `web_search`, so an explore plan can relay it.
pub fn modules_serve_web_search(modules: &[Value]) -> bool {
    modules
        .iter()
        .any(|module| module_tools(module).any(|tool| tool["name"] == DIRECT_WEB_SEARCH))
}

/// Compose the reader plan for `lane`. `aft` is the repository provider and
/// the read tools it serves for the reader preset.
pub fn compose(
    lane: Lane,
    aft_provider: &str,
    aft_tools: Vec<ComposedTool>,
    aft_notice_templates: &[Template],
    modules: &[Value],
    search: Vec<ToolItem>,
    codemode: Option<ToolItem>,
    runner: RunnerCapabilities,
    relay_web_search: bool,
    legacy_submit: bool,
) -> Result<LaneDraft, String> {
    if !matches!(lane, Lane::Map | Lane::Explore) {
        return Err("only map and explore sessions send a fetch plan".into());
    }
    let fetch = core_catalog(modules, lane, relay_web_search, legacy_submit)?;
    let answer = answer_catalog(
        &json!({"preset": SessionKind::Reader.role_preset(), "params": fetch.core_params}),
        &fetch,
    )
    .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let core_tools = manifest_from_answer(CORE_PROVIDER, &answer)
        .map_err(|error| error.to_string())?
        .tools;
    let manifests = Manifests {
        core: core_tools,
        aft: Some(aft_tools),
        context_provider: None,
        context_provider_compacting: false,
    };
    let mut spec = session_spec(
        SessionKind::Reader,
        worker_role_item(lane.role()),
        &manifests,
        runner,
    );
    for item in &mut spec.tool_items {
        if item.item.provider == AFT_PROVIDER {
            item.item.provider = aft_provider.to_owned();
            item.item.params.clear();
        }
    }
    // Core supplies the reader's frozen role text. Fetching repository tools
    // must not add another provider's instructions to that role's prompt.
    spec.system_text_items
        .retain(|item| item.provider != AFT_PROVIDER);
    if let Some(core_item) = spec
        .tool_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.item.provider))
    {
        core_item.item.params = fetch.core_params.clone();
    }
    spec.tool_items.extend(search);
    if let Some(codemode) = codemode {
        spec.tool_items.push(codemode);
    }
    spec.apply_session_notice_declarations(
        modules,
        crate::clock::now_ms(),
        SessionKind::Reader,
        aft_provider,
    );
    spec.apply_notice_templates([(aft_provider, aft_notice_templates)]);
    name_app_reader(&mut spec, modules);
    check_lane_forwarding(&spec)?;
    if crate::fetch_plan::required::acts_on_files(&spec) {
        // A lane's plan holds none of the checks that its Fonso's persona may
        // require of such a tool. Coding workers inherit those.
        return Err("a sidekick lane serves no tool that runs commands or changes files".into());
    }
    Ok(LaneDraft { spec, fetch })
}

/// Let the capability-selected app server read the transcript without granting sends.
fn name_app_reader(spec: &mut PlanSpec, modules: &[Value]) {
    if spec.runner_capabilities.declares_app_readers {
        spec.readers
            .extend(crate::fetch_plan::app_server::select(modules).map(str::to_owned));
    }
}

/// A built-in review stays tool-free; only the system text moves from the inline
/// send to the frozen catalog answer. `None` when no app server can read it on
/// this `runner`, unless the review needs a plan for another reason.
pub fn compose_review(
    modules: &[Value],
    runner: RunnerCapabilities,
    needs_plan: bool,
) -> Option<LaneDraft> {
    let lane = Lane::Review;
    let mut text = worker_role_item(lane.role());
    text.preset = Some(SessionKind::Reader.role_preset().into());
    let mut spec = PlanSpec {
        non_person: true,
        runner_capabilities: runner,
        system_text_items: vec![text],
        ..Default::default()
    };
    name_app_reader(&mut spec, modules);
    (needs_plan || !spec.readers.is_empty()).then(|| LaneDraft {
        spec,
        fetch: LanePlanFetch {
            role: lane.role().into(),
            core_params: Map::new(),
            catalog_tools: Vec::new(),
            role_text: String::new(),
            role_source: Value::Null,
            program_tools: None,
        },
    })
}

/// Answer core's `tool.catalog` for a session whose plan was frozen in `fetch`.
pub fn answer_catalog(
    arguments: &Value,
    fetch: &LanePlanFetch,
) -> Result<Value, subc_protocol::ErrorBody> {
    use crate::tool_provider_errors as errors;
    let request: CatalogRequest = serde_json::from_value(arguments.clone()).map_err(|error| {
        errors::invalid_request("arguments", format!("tool.catalog arguments: {error}"))
    })?;
    let text_only = request.preset.is_none() && request.system_text.is_some();
    if let Some(preset) = request.preset.as_deref() {
        if preset != SessionKind::Reader.role_preset() {
            return Err(errors::invalid_request(
                "preset",
                format!("a sidekick lane serves the reader preset, not {preset:?}"),
            ));
        }
    }
    let tool_fetch = request.params == fetch.core_params;
    let text_fetch = request.system_text.as_ref().is_some_and(|item| {
        item.preset.as_deref() == Some(SessionKind::Reader.role_preset())
            && item.params.get("role").and_then(Value::as_str) == Some(fetch.role.as_str())
            && item.params.len() == 1
    });
    if !tool_fetch && !text_fetch && !text_only {
        return Err(errors::invalid_request(
            "params",
            "sidekick lane catalog accepts only its frozen reader preset",
        ));
    }
    if text_only && !text_fetch {
        return Err(errors::invalid_request(
            "system_text",
            "sidekick lane text must name its frozen reader role",
        ));
    }
    // A system-text item grants no tools. Broca may fetch it separately from
    // the tool item, even when both items name core as their provider.
    let tools: Vec<CatalogTool> = if text_only {
        Vec::new()
    } else {
        fetch
            .catalog_tools
            .iter()
            .map(|tool| serde_json::from_value(tool.clone()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| errors::invalid_request("tools", error.to_string()))?
    };
    let composition = request.composition.as_ref().map(|composition| {
        composition_digest(&Value::Object(composition.clone())).unwrap_or_else(|_| String::new())
    });
    let text = if text_fetch || request.system_text.is_some() {
        let item = request.system_text.clone().unwrap_or_else(|| {
            cortexkit_role_tool_provider::catalog::SystemTextItem::new({
                let mut params = Map::new();
                params.insert("role".into(), json!(fetch.role));
                params
            })
            .with_preset(SessionKind::Reader.role_preset())
        });
        if item.preset.as_deref() != Some(SessionKind::Reader.role_preset())
            || item.params.get("role").and_then(Value::as_str) != Some(fetch.role.as_str())
        {
            return Err(errors::invalid_request(
                "system_text",
                "sidekick lane text must name its frozen reader role",
            ));
        }
        let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
        Some(crate::forwarding_provider::system_text::answer_body(
            &item,
            crate::forwarding_provider::system_text::ResolvedText {
                text: fetch.role_text.clone(),
                source: fetch.role_source.clone(),
            },
            composition.clone(),
            &names,
        ))
    } else {
        None
    };
    let mut content = json!({
        "preset": if text_only { Value::Null } else { json!(SessionKind::Reader.role_preset()) },
        "tools": tools.clone(),
    });
    if let Some(digest) = &composition {
        if !digest.is_empty() {
            content["composition_digest"] = json!(digest);
        }
    }
    if let Some(body) = &text {
        content["system_text"] = serde_json::to_value(body).expect("system_text serializes");
    }
    let catalog_digest = crate::fetch_plan::plan::jcs_digest(&content).unwrap_or_default();
    let generation = catalog_digest.clone();
    if request.digest_only == Some(true) {
        return Ok(json!({ "generation": generation, "catalog_digest": catalog_digest }));
    }
    let mut answer = CatalogAnswer::new(generation, catalog_digest).with_tools(tools);
    if let Some(digest) = composition.filter(|digest| !digest.is_empty()) {
        answer = answer.with_composition_digest(digest);
    }
    if let Some(body) = text {
        answer = answer.with_system_text(body);
    }
    Ok(serde_json::to_value(answer).expect("a catalog answer serializes"))
}

/// Core's reader tools for one lane: history and JSON, the lane's submit, and
/// web search when the lane relays it. Built from the same catalog answer the
/// session fetch returns.
fn core_catalog(
    modules: &[Value],
    lane: Lane,
    relay_web_search: bool,
    legacy_submit: bool,
) -> Result<LanePlanFetch, String> {
    let exclude = if relay_web_search {
        Vec::new()
    } else {
        vec![DIRECT_WEB_SEARCH]
    };
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(modules);
    let base = crate::forwarding_provider::answer_catalog(
        &json!({
            "preset": SessionKind::Reader.role_preset(),
            "params": {"exclude": exclude},
        }),
        &served,
    )
    .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let mut tools: Vec<CatalogTool> = serde_json::from_value(base["tools"].clone())
        .map_err(|error| format!("reader catalog tools: {error}"))?;
    tools.retain(|tool| tool.name != DIRECT_WEB_SEARCH || relay_web_search);
    if legacy_submit {
        tools.push(submit_catalog_tool(lane)?);
    }
    if relay_web_search {
        tools.push(web_search_catalog_tool(modules));
    }
    let mut params = Map::new();
    params.insert("exclude".into(), json!(exclude));
    if legacy_submit {
        params.insert(SUBMIT_PARAM.into(), json!(lane.as_str()));
    }
    if relay_web_search {
        params.insert(RELAY_WEB_SEARCH_PARAM.into(), json!(true));
    }
    let catalog_tools: Vec<Value> = tools
        .iter()
        .map(|tool| serde_json::to_value(tool).expect("catalog tool serializes"))
        .collect();
    Ok(LanePlanFetch {
        role: lane.role().to_owned(),
        core_params: params,
        catalog_tools,
        role_text: String::new(),
        role_source: Value::Null,
        program_tools: None,
    })
}

pub fn submit_catalog_tool(lane: Lane) -> Result<CatalogTool, String> {
    let declaration = match lane {
        Lane::Map => crate::sidekick::lanes::map::submit_tool_declaration(),
        Lane::Explore => crate::sidekick::lanes::explore::submit_tool_declaration(),
        Lane::Review => return Err("review sessions declare no submit tool".into()),
    };
    Ok(catalog_tool(&declaration, &[])?
        .with_version(crate::forwarding_provider::owned_version("submit")))
}

fn web_search_catalog_tool(modules: &[Value]) -> CatalogTool {
    let provider = modules
        .iter()
        .find_map(|module| module_tools(module).find(|tool| tool["name"] == DIRECT_WEB_SEARCH));
    // Keep the provider's own description when it has one, so the session
    // reads the same sentence the inline declaration used to carry. The
    // schema falls back to core's flat copy when the provider's is missing
    // or not a flat object.
    let description = provider
        .and_then(|tool| tool["description"].as_str())
        .filter(|text| !text.is_empty())
        .unwrap_or(crate::forwarding_provider::WEB_SEARCH_DESCRIPTION);
    let provider_schema = provider.and_then(|tool| {
        tool.get("schema")
            .or_else(|| tool.get("input_schema"))
            .filter(|schema| schema.is_object())
            .cloned()
    });
    let tags = provider
        .map(|tool| string_tags(&tool["capabilities"]))
        .filter(|tags| !tags.is_empty())
        .unwrap_or_else(|| {
            crate::forwarding_provider::ForwardingTool::WebSearch
                .capabilities()
                .into_iter()
                .map(str::to_owned)
                .collect()
        });
    let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
    let declaration = json!({
        "name": DIRECT_WEB_SEARCH,
        "description": description,
        "input_schema": provider_schema.unwrap_or_else(crate::forwarding_provider::web_search_input_schema),
    });
    catalog_tool(&declaration, &tag_refs).unwrap_or_else(|_| {
        catalog_tool(
            &json!({
                "name": DIRECT_WEB_SEARCH,
                "description": description,
                "input_schema": crate::forwarding_provider::web_search_input_schema(),
            }),
            &tag_refs,
        )
        .expect("core web_search schema is flat")
    })
}

pub fn catalog_tool(declaration: &Value, capabilities: &[&str]) -> Result<CatalogTool, String> {
    let name = declaration["name"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "a lane tool declaration has no name".to_string())?;
    let schema = declaration
        .get("input_schema")
        .or_else(|| declaration.get("schema"))
        .cloned()
        .filter(|schema| schema.is_object())
        .unwrap_or_else(|| json!({"type": "object"}));
    let digest = schema_digest(&schema).map_err(|error| format!("{name} schema: {error}"))?;
    let mut tool = CatalogTool::new(
        name,
        &digest,
        crate::forwarding_provider::TOOL_SEMANTICS,
        schema,
    )
    .with_capabilities(capabilities.iter().map(|tag| (*tag).to_owned()).collect());
    if let Some(description) = declaration["description"].as_str() {
        tool = tool.with_description(description);
    }
    Ok(tool)
}

/// A lane plan may serve web search from core, so the paid-search allowance
/// still sees the call. Browser and computer still come only from core.
fn check_lane_forwarding(spec: &crate::fetch_plan::plan::PlanSpec) -> Result<(), String> {
    for item in &spec.tool_items {
        for tool in &item.tools {
            let core = prefrontal_core::is_self(&item.item.provider);
            if !core && crate::fetch_plan::plan::CORE_ONLY_TOOLS.contains(&tool.name.as_str()) {
                return Err(PlanError::ForwardingRule {
                    provider: item.item.provider.clone(),
                    tool: tool.name.clone(),
                }
                .to_string());
            }
        }
    }
    Ok(())
}

fn module_tools(module: &Value) -> impl Iterator<Item = &Value> {
    module["roles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|role| role["role"] == "tool_provider")
        .flat_map(|role| role["tools"].as_array().into_iter().flatten())
}

fn tags_of(modules: &[Value], module_id: &str, name: &str) -> Vec<String> {
    modules
        .iter()
        .filter(|module| module["module_id"] == module_id)
        .flat_map(module_tools)
        .find(|tool| tool["name"] == name)
        .map(|tool| string_tags(&tool["capabilities"]))
        .unwrap_or_default()
}

fn string_tags(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// Select read-only tools.
pub fn select_reader_tools(modules: &[Value]) -> Result<Vec<Value>, ManagerOpError> {
    use crate::forwarding_provider::{answer_catalog, ServedTools, PRESET_READER};
    let mut selected = Vec::new();
    for module in modules {
        let Some(module_id) = module["module_id"].as_str().filter(|id| !id.is_empty()) else {
            continue;
        };
        for role in module["roles"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|role| role["role"] == "tool_provider")
        {
            let mut seen = std::collections::HashSet::new();
            let tools: Vec<_> = role["tools"].as_array().into_iter().flatten().filter_map(|tool| {
                let name = tool["name"].as_str()?;
                if !READ_TOOLS.contains(&name) || !seen.insert(name.to_owned()) { return None; }
                let schema = tool.get("schema").or_else(|| tool.get("input_schema")).filter(|schema| schema.is_object())?;
                Some(json!({"name":name,"module":module_id,"description":tool["description"].as_str().unwrap_or_default(),"input_schema":schema}))
            }).collect();
            if tools.iter().any(|tool| tool["name"] == "read") && tools.len() > selected.len() {
                selected = tools;
            }
        }
    }
    if selected.is_empty() {
        return Err(ManagerOpError {
            code: "reader_tools_unavailable",
            message: "no tool provider serves file reading".to_owned(),
        });
    }
    let catalog: cortexkit_role_tool_provider::catalog::CatalogAnswer = serde_json::from_value(
        answer_catalog(
            &json!({"preset":PRESET_READER,"params":{}}),
            &ServedTools::from_catalog_modules(&[]),
        )
        .expect("core reader catalog request is valid"),
    )
    .expect("core catalog answer matches the role contract");
    selected.extend(catalog.tools.into_iter().map(|tool| json!({
        "name":tool.name,"module":prefrontal_core::MODULE_ID,"description":tool.description,"input_schema":tool.input_schema
    })));
    // Legacy Plexus registrations expose web_search only in the daemon catalog,
    // without tool-provider/v1 or search tags. Preserve that advertised schema
    // as a compatibility fallback, but route calls through core's budget relay.
    // Protocol registrations must pass the role's filter-support preflight instead;
    // otherwise this fallback would bypass a refused or unsupported search grant.
    let legacy_web = modules
        .iter()
        .filter(|module| module["module_id"] == "plexus")
        .filter(|module| {
            !crate::fetch_plan::preflight::catalog_claims_tool_provider(
                modules,
                module["module_id"].as_str().unwrap_or_default(),
            )
        })
        .flat_map(|module| module["roles"].as_array().into_iter().flatten())
        .filter(|role| role["role"] == "tool_provider")
        .flat_map(|role| role["tools"].as_array().into_iter().flatten())
        .find(|tool| tool["name"] == "web_search");
    if let Some(web) = legacy_web {
        if let Some(mut schema) = web.get("schema").cloned() {
            if let Some(properties) = schema.get_mut("properties").and_then(Value::as_object_mut) {
                properties.remove("agent_assertion");
            }
            if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
                required.retain(|name| name != "agent_assertion");
            }
            selected.push(json!({"name":web["name"],"module":prefrontal_core::MODULE_ID,"description":web["description"].as_str().unwrap_or_default(),"input_schema":schema}));
        }
    }
    Ok(selected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lane_has_no_tool_that_runs_commands_or_changes_files() {
        let lane = |tool: ComposedTool| {
            compose(
                Lane::Explore,
                AFT_PROVIDER,
                vec![tool],
                &[],
                &[],
                vec![],
                None,
                RunnerCapabilities::default(),
                false,
                true,
            )
        };
        lane(ComposedTool::new("read", &["code.read/v1"])).unwrap();
        for tag in ["code.edit/v1", "shell.exec/v1"] {
            assert_eq!(
                lane(ComposedTool::new("read", &["code.read/v1", tag])).unwrap_err(),
                "a sidekick lane serves no tool that runs commands or changes files",
                "{tag}"
            );
        }
    }
}
