//! Discover tool providers by their protocol claim and select tools by contract.

use std::{collections::BTreeSet, future::Future, path::Path};

use futures_util::stream::{self, StreamExt};
use serde_json::{json, Map, Value};

use super::preflight::{
    catalog_claims_tool_provider, missing_tool_provider_claim, Discovery, Manifest, PreflightError,
    PreflightPort, Preflighter,
};
use super::provider::ProviderObservation;
use super::transport::PREFLIGHT_CONCURRENCY;

/// Public searches use generic tags distinct from code.search/v1, which grants
/// searches of the session's own workspace rather than public code.
pub const SEARCH_GRANT_CAPABILITIES: [&str; 2] = ["code.search.public/v1", "web.search/v1"];
pub const PUBLIC_CODE_SEARCH: &str = SEARCH_GRANT_CAPABILITIES[0];
pub const WEB_SEARCH: &str = SEARCH_GRANT_CAPABILITIES[1];
pub const REPOSITORY_READ: &str = "code.read/v1";
pub const CONTEXT_NOTES: &str = "magic-context:notes/v1";

// Teaching is prompt text and must come from a reserved, operator-placed binary.
// With this module_id reserved in subc.jsonc, require the exact ID and
// nonce_verified == true in the daemon catalog; see subc_control::CatalogEntry::nonce_verified.
const RICH_UI_TEACHING_MODULE: &str = "occipital";

#[derive(Debug, Clone)]
pub struct ProviderCatalog {
    pub module: String,
    pub manifest: Manifest,
    pub preset: Option<String>,
}

impl ProviderCatalog {
    pub fn has(&self, capability: &str) -> bool {
        self.manifest
            .tools
            .iter()
            .any(|tool| tool.capabilities.iter().any(|tag| tag == capability))
    }

    /// Selection uses tool-level tags, never a module's name or its other tools.
    pub fn selected(&self, capabilities: &[&str]) -> Vec<super::plan::ComposedTool> {
        self.manifest
            .tools
            .iter()
            .filter(|tool| {
                tool.capabilities
                    .iter()
                    .any(|tag| capabilities.contains(&tag.as_str()))
            })
            .cloned()
            .collect()
    }

    pub fn declarations(&self, capability: &str, relay: Option<&str>) -> Vec<Value> {
        let selected = self.selected(&[capability]);
        self.manifest.catalog_tools.iter().filter(|tool| {
            selected.iter().any(|selected| tool["name"].as_str() == Some(selected.name.as_str()))
        }).map(|tool| json!({
            "name": tool["name"],
            "description": tool.get("description").and_then(Value::as_str).unwrap_or_default(),
            "input_schema": tool.get("input_schema").or_else(|| tool.get("schema")).cloned().unwrap_or_else(|| json!({"type":"object"})),
            "module": relay.unwrap_or(&self.module),
        })).collect()
    }
}

pub(super) fn provider_names(modules: &[Value]) -> Vec<&str> {
    let mut names: Vec<_> = modules
        .iter()
        .filter_map(|module| module["module_id"].as_str())
        .filter(|module| {
            !prefrontal_core::is_self(&*module) && catalog_claims_tool_provider(modules, module)
        })
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Query Occipital for teaching only when its daemon catalog entry has `nonce_verified: true`.
pub async fn discover_rich_ui_with_log<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    unavailable_text: &mut BTreeSet<String>,
    mut log: impl FnMut(&str),
) -> Option<super::plan::PlanItem> {
    let module = RICH_UI_TEACHING_MODULE;
    if let Some(missing) = missing_tool_provider_claim(modules, module) {
        record_rich_ui_observation(unavailable_text, observations, missing.observation());
        if preflighter.mark_rich_ui_source_refused(module) {
            log(&format!(
                "[preflight] rich-UI teaching provider {module} skipped: discovery refused or unready (no tool-provider/v1 catalog claim)"
            ));
        }
        return None;
    }
    if modules
        .iter()
        .any(|entry| entry["module_id"] == module && entry["ready"] == Value::Bool(false))
    {
        record_rich_ui_observation(
            unavailable_text,
            observations,
            ProviderObservation::Unavailable {
                stage: "discovery",
                error: "module_warming".into(),
            },
        );
        if preflighter.mark_rich_ui_source_refused(module) {
            log(&format!(
                "[preflight] rich-UI teaching provider {module} skipped: discovery refused or unready"
            ));
        }
        return None;
    }
    if !modules
        .iter()
        .any(|entry| entry["module_id"] == module && entry["nonce_verified"] == Value::Bool(true))
    {
        record_rich_ui_observation(
            unavailable_text,
            observations,
            ProviderObservation::Unavailable {
                stage: "discovery",
                error: "rule=daemon_nonce_verification_required".into(),
            },
        );
        if preflighter.mark_rich_ui_source_refused(module) {
            log(&format!(
                "[preflight] rich-UI teaching provider {module} refused: module claims tool-provider without the daemon's launch verification; no teaching is used"
            ));
        }
        return None;
    }
    match preflighter.discovery(modules, module, cwd).await {
        Ok(Discovery::Confirmed) => {}
        result => {
            let observation = match &result {
                Ok(Discovery::MissingClaim(missing)) => missing.observation(),
                Ok(Discovery::Unconfirmed) => ProviderObservation::Unavailable {
                    stage: "discovery",
                    error: "rule=tool_provider_confirmation_required".into(),
                },
                Err(error) => ProviderObservation::failed("role.describe", error),
                Ok(Discovery::Confirmed) => unreachable!(),
            };
            record_rich_ui_observation(unavailable_text, observations, observation);
            if preflighter.mark_rich_ui_source_refused(module) {
                let reason = match result {
                    Ok(_) => "discovery refused or unready".to_owned(),
                    Err(error) => format!("discovery refused or unready: {error}"),
                };
                log(&format!(
                    "[preflight] rich-UI teaching provider {module} skipped: {reason}"
                ));
            }
            return None;
        }
    }
    // A role name selects text only when the provider lists that preset.
    let result = async {
        let default = preflighter
            .manifest(module, cwd, "", &Map::new(), refresh)
            .await?;
        let selected = preflighter.listed_preset(module, &default, preset);
        let manifest = preflighter
            .text_manifest(module, cwd, selected.unwrap_or(""), refresh)
            .await?;
        Ok::<_, PreflightError>((manifest, selected))
    }
    .await;
    match result {
        Ok((manifest, selected))
            if manifest
                .system_text
                .as_ref()
                .is_some_and(|text| text.rich_ui.is_some()) =>
        {
            record_rich_ui_observation(
                unavailable_text,
                observations,
                ProviderObservation::Available,
            );
            let mut item = super::plan::PlanItem::new(module, selected.unwrap_or(""), json!({}));
            item.preset = selected.map(str::to_owned);
            Some(item)
        }
        Ok(_) => {
            record_rich_ui_observation(
                unavailable_text,
                observations,
                ProviderObservation::Refused {
                    stage: "system_text",
                    error: "no system_text.rich_ui in the reply".into(),
                },
            );
            if preflighter.mark_rich_ui_source_refused(module) {
                log(&format!(
                    "[preflight] rich-UI teaching provider {module} skipped: no system_text.rich_ui in the reply"
                ));
            }
            None
        }
        Err(error) => {
            let observation = ProviderObservation::failed("system_text", &error);
            record_rich_ui_observation(unavailable_text, observations, observation);
            if preflighter.mark_rich_ui_source_refused(module) {
                log(&format!(
                    "[preflight] rich-UI teaching provider {module} skipped: request error: {error}"
                ));
            }
            None
        }
    }
}

fn record_rich_ui_observation(
    unavailable_text: &mut BTreeSet<String>,
    observations: &mut super::provider::ProviderObservations,
    observation: ProviderObservation,
) {
    if matches!(observation, ProviderObservation::Unavailable { .. }) {
        unavailable_text.insert(RICH_UI_TEACHING_MODULE.to_owned());
    }
    observations.insert(RICH_UI_TEACHING_MODULE.to_owned(), observation);
}

/// Preflight ordinary tool providers. A preset names a variant the provider
/// itself defines, so every provider is first asked for its default catalog:
/// no preset and no params. Only a provider listing the requested preset is
/// preflighted again with that preset and its params; its plan items carry
/// the same request. Tool capability tags do not declare catalog variants.
pub async fn discover<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    params: &Map<String, Value>,
    refresh: bool,
) -> Vec<Result<ProviderCatalog, PreflightError>> {
    discover_with_observations(
        preflighter,
        modules,
        cwd,
        preset,
        params,
        refresh,
        &mut Default::default(),
        false,
    )
    .await
}

pub fn aft_notice_templates_verified(modules: &[Value]) -> bool {
    modules.iter().any(|entry| {
        entry["module_id"] == super::plan::AFT_PROVIDER
            && entry["nonce_verified"] == Value::Bool(true)
    })
}

pub async fn discover_with_observations<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    params: &Map<String, Value>,
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    notice_templates: bool,
) -> Vec<Result<ProviderCatalog, PreflightError>> {
    discover_for_tags(
        preflighter,
        modules,
        cwd,
        preset,
        params,
        refresh,
        observations,
        notice_templates,
        &[REPOSITORY_READ],
    )
    .await
}

pub(crate) async fn discover_for_tags<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    params: &Map<String, Value>,
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    notice_templates: bool,
    wanted: &[&str],
) -> Vec<Result<ProviderCatalog, PreflightError>> {
    let names = provider_names(modules);
    let mut reads = Vec::with_capacity(names.len());
    for &module in &names {
        reads.push(read_provider(
            preflighter,
            modules,
            module,
            cwd,
            preset,
            params,
            refresh,
            notice_templates,
            wanted,
        ));
    }
    let mut providers = Vec::new();
    for (module, answer) in names
        .iter()
        .zip(side_by_side(preflighter, &names, reads).await)
    {
        if let Some(observation) = answer.observation {
            observations.insert((*module).to_owned(), observation);
        }
        let Some(result) = answer.catalog else {
            continue;
        };
        if let Err(error) = &result {
            observations
                .entry((*module).to_owned())
                .and_modify(|observation| {
                    if *observation == ProviderObservation::Available {
                        *observation = ProviderObservation::failed("tool.catalog", error);
                    }
                })
                .or_insert_with(|| ProviderObservation::failed("tool.catalog", error));
        }
        providers.push(result);
    }
    providers
}

/// Wait for one read per provider and return the answers in the order of
/// `names`. The providers don't depend on each other, and a first message waits
/// for all of them, so they are asked at the same time. What the caller does with
/// the answers doesn't depend on which provider answered first.
async fn side_by_side<P: PreflightPort, F: Future>(
    preflighter: &Preflighter<P>,
    names: &[&str],
    reads: Vec<F>,
) -> Vec<F::Output> {
    let noted = preflighter.unavailable_fetches();
    // Every request also takes a slot of the gate that all launches share, so
    // this limit only keeps one launch from filling that queue.
    let mut numbered = Vec::with_capacity(reads.len());
    for (place, read) in reads.into_iter().enumerate() {
        numbered.push(async move { (place, read.await) });
    }
    let mut answers: Vec<_> = stream::iter(numbered)
        .buffer_unordered(PREFLIGHT_CONCURRENCY)
        .collect()
        .await;
    answers.sort_by_key(|(place, _)| *place);
    preflighter.sort_unavailable_fetches(noted, names);
    answers.into_iter().map(|(_, answer)| answer).collect()
}

/// What one provider's read adds to a composition. Without a `catalog` the
/// provider has no part in the plan.
struct ProviderAnswer<C> {
    observation: Option<ProviderObservation>,
    catalog: Option<C>,
}

impl<C> ProviderAnswer<C> {
    fn left_out(observation: Option<ProviderObservation>) -> Self {
        Self {
            observation,
            catalog: None,
        }
    }
}

/// Ask one provider for its description, then its default catalog, then the
/// preset if it lists it. Each request depends on the answer before it.
async fn read_provider<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    cwd: &Path,
    preset: &str,
    params: &Map<String, Value>,
    refresh: bool,
    notice_templates: bool,
    wanted: &[&str],
) -> ProviderAnswer<Result<ProviderCatalog, PreflightError>> {
    let aft_templates = notice_templates && module == super::plan::AFT_PROVIDER;
    let verified_aft = aft_notice_templates_verified(modules);
    if aft_templates && !verified_aft {
        preflighter.log_provider_skip(
            module,
            "notice_templates",
            preset,
            "rule=daemon_nonce_verification_required; notice templates omitted",
        );
    }
    let notice_templates = aft_templates && verified_aft;
    match preflighter.discovery(modules, module, cwd).await {
        Ok(Discovery::MissingClaim(missing)) => {
            return ProviderAnswer::left_out(Some(missing.observation()));
        }
        Ok(Discovery::Unconfirmed) => {
            return ProviderAnswer::left_out(Some(ProviderObservation::Refused {
                stage: "discovery",
                error: "rule=tool_provider_confirmation_required".into(),
            }));
        }
        Err(error) => {
            return ProviderAnswer {
                observation: Some(ProviderObservation::failed("role.describe", &error)),
                catalog: Some(Err(error)),
            };
        }
        Ok(Discovery::Confirmed) => {}
    }
    if serves_none_of(preflighter, module, wanted) {
        return ProviderAnswer::left_out(None);
    }
    let catalog = async {
        let default = preflighter
            .manifest_with_notice_templates(module, cwd, "", &Map::new(), refresh, notice_templates)
            .await?;
        let selected = preflighter.listed_preset(module, &default, preset);
        let manifest = match selected {
            Some(preset) => {
                preflighter
                    .manifest_with_notice_templates(
                        module,
                        cwd,
                        preset,
                        params,
                        refresh,
                        notice_templates,
                    )
                    .await?
            }
            None => default,
        };
        Ok::<_, PreflightError>(ProviderCatalog {
            module: module.to_owned(),
            manifest: manifest.for_classic(modules, module),
            preset: selected.map(str::to_owned),
        })
    }
    .await;
    ProviderAnswer {
        observation: None,
        catalog: Some(catalog),
    }
}

/// Whether the provider's description lists its tools' tags and none of them is
/// `wanted`, so that its catalog needn't be read.
fn serves_none_of<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    module: &str,
    wanted: &[&str],
) -> bool {
    preflighter
        .cache
        .role_description(module)
        .is_some_and(|role| {
            !role.tool_capabilities.is_empty()
                && !role
                    .tool_capabilities
                    .iter()
                    .any(|tag| wanted.contains(&tag.as_str()))
        })
}

/// The runner fetches this catalog directly, so only a catalog whose tools
/// all have a wanted tag can become a direct item.
pub async fn discover_search<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    capabilities: &[&str],
    refresh: bool,
) -> Vec<ProviderCatalog> {
    discover_search_with_log(
        preflighter,
        modules,
        cwd,
        preset,
        capabilities,
        refresh,
        |line| eprintln!("{line}"),
    )
    .await
}

pub async fn discover_search_with_log<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    capabilities: &[&str],
    refresh: bool,
    log: impl FnMut(&str),
) -> Vec<ProviderCatalog> {
    discover_search_observed(
        preflighter,
        modules,
        cwd,
        preset,
        capabilities,
        refresh,
        &mut Default::default(),
        log,
    )
    .await
}

pub(super) async fn discover_search_observed<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    capabilities: &[&str],
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    mut log: impl FnMut(&str),
) -> Vec<ProviderCatalog> {
    let names = provider_names(modules);
    let mut reads = Vec::with_capacity(names.len());
    for &module in &names {
        reads.push(read_search_provider(
            preflighter,
            modules,
            module,
            cwd,
            preset,
            capabilities,
            refresh,
        ));
    }
    let mut providers = Vec::new();
    for (module, (answer, lines)) in names
        .iter()
        .zip(side_by_side(preflighter, &names, reads).await)
    {
        if let Some(observation) = answer.observation {
            observations.insert((*module).to_owned(), observation);
        }
        for line in &lines {
            log(line);
        }
        providers.extend(answer.catalog);
    }
    providers
}

/// Ask one search provider for the catalog that a runner will fetch from it.
/// Also returns the lines to log about it.
async fn read_search_provider<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    cwd: &Path,
    preset: &str,
    capabilities: &[&str],
    refresh: bool,
) -> (ProviderAnswer<ProviderCatalog>, Vec<String>) {
    match preflighter.discover(modules, module, cwd).await {
        Ok(true) => (),
        Ok(false) => {
            let line = format!("[preflight] direct_search_provider_skipped provider={module} code=tool_provider_unconfirmed");
            return (ProviderAnswer::left_out(None), vec![line]);
        }
        Err(error) => return refused_search(module, "role.describe", &error),
    }
    if serves_none_of(preflighter, module, capabilities) {
        return (ProviderAnswer::left_out(None), Vec::new());
    }
    let (manifest, selected) = match preflighter
        .direct_catalog(module, cwd, preset, refresh)
        .await
    {
        Ok(Some(catalog)) => catalog,
        Ok(None) => return (ProviderAnswer::left_out(None), Vec::new()),
        Err(error) => return refused_search(module, "tool.catalog", &error),
    };
    let mut lines = Vec::new();
    if manifest.tools.is_empty() {
        preflighter.log_provider_skip_with(
            module,
            "direct_catalog_empty",
            preset,
            "the provider listed no tools for this session's preset; its tools are left out of the plan",
            |line| lines.push(line.to_owned()),
        );
        return (ProviderAnswer::left_out(None), lines);
    }
    let wanted =
        |tool: &Value| super::preflight::catalog_tool_matches_capabilities(tool, capabilities);
    if !manifest.catalog_tools.iter().all(wanted) {
        if !manifest.catalog_tools.iter().any(wanted) {
            return (ProviderAnswer::left_out(None), lines);
        }
        let reason = "the provider's catalog for this session holds tools beyond the ones asked for; prefrontal leaves the provider out of the plan rather than give the agent extra tools";
        preflighter.log_provider_skip_with(
            module,
            "direct_catalog_extra_tools",
            preset,
            reason,
            |line| lines.push(line.to_owned()),
        );
        let refused = ProviderObservation::Refused {
            stage: "composition",
            error: reason.into(),
        };
        return (ProviderAnswer::left_out(Some(refused)), lines);
    }
    lines.push(format!(
        "[preflight] direct_search_preflight_accepted provider={module} tools={}",
        manifest.tools.len()
    ));
    let catalog = ProviderCatalog {
        module: module.to_owned(),
        manifest: manifest.for_classic(modules, module),
        preset: selected,
    };
    let answer = ProviderAnswer {
        observation: None,
        catalog: Some(catalog),
    };
    (answer, lines)
}

fn refused_search(
    module: &str,
    stage: &'static str,
    error: &PreflightError,
) -> (ProviderAnswer<ProviderCatalog>, Vec<String>) {
    let line = format!(
        "[preflight] direct_search_provider_skipped provider={module} code={}: {error}",
        error.code()
    );
    let observation = ProviderObservation::failed(stage, error);
    (ProviderAnswer::left_out(Some(observation)), vec![line])
}

/// Preflight search tools that core declares individually rather than letting
/// the runner fetch a provider catalog. Keep the provider's tool definitions
/// and order, but grant only matching tool tags.
pub async fn discover_relayed_search<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    capabilities: &[&str],
    refresh: bool,
) -> Vec<ProviderCatalog> {
    discover_relayed_search_with_log(
        preflighter,
        modules,
        cwd,
        preset,
        capabilities,
        refresh,
        |line| eprintln!("{line}"),
    )
    .await
}

async fn discover_relayed_search_with_log<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    preset: &str,
    capabilities: &[&str],
    refresh: bool,
    mut log: impl FnMut(&str),
) -> Vec<ProviderCatalog> {
    let mut providers = Vec::new();
    for module in provider_names(modules) {
        if preflighter.discover(modules, module, cwd).await != Ok(true) {
            continue;
        }
        if preflighter
            .cache
            .role_description(module)
            .is_some_and(|role| {
                !role.tool_capabilities.is_empty()
                    && !role
                        .tool_capabilities
                        .iter()
                        .any(|tag| capabilities.contains(&tag.as_str()))
            })
        {
            continue;
        }
        let Ok((mut manifest, selected)) = preflighter
            .relay_catalog(module, cwd, preset, refresh)
            .await
        else {
            continue;
        };
        if manifest.tools.is_empty() {
            preflighter.log_provider_skip_with(
                module,
                "relayed_search_catalog_empty",
                selected.as_deref().unwrap_or(""),
                "the provider listed no search tools for this session; it is not used for search",
                &mut log,
            );
            continue;
        }
        manifest.retain_capabilities(capabilities);
        let manifest = manifest.for_classic(modules, module);
        if !manifest.tools.is_empty() {
            providers.push(ProviderCatalog {
                module: module.to_owned(),
                manifest,
                preset: selected,
            });
        }
    }
    providers
}

pub const CHAT_GATEWAY_CAPABILITY: &str = "chat-gateway/v1";

pub async fn discover_head_codemode<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    log: impl FnMut(&str),
) -> Option<ProviderCatalog> {
    discover_head_capability(
        preflighter,
        modules,
        cwd,
        refresh,
        observations,
        crate::persona::tool_gate::CODEMODE_CAPABILITY,
        "head_codemode_item_omitted",
        log,
    )
    .await
}

pub async fn discover_head_chat_gateway<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    log: impl FnMut(&str),
) -> Option<ProviderCatalog> {
    discover_head_capability(
        preflighter,
        modules,
        cwd,
        refresh,
        observations,
        CHAT_GATEWAY_CAPABILITY,
        "head_chat_gateway_item_omitted",
        log,
    )
    .await
}

async fn discover_head_capability<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    cwd: &Path,
    refresh: bool,
    observations: &mut super::provider::ProviderObservations,
    tag: &str,
    omitted_label: &str,
    mut log: impl FnMut(&str),
) -> Option<ProviderCatalog> {
    let mut declarers = Vec::new();
    for module in provider_names(modules) {
        if preflighter.discover(modules, module, cwd).await == Ok(true)
            && preflighter
                .cache
                .role_description(module)
                .is_some_and(|role| {
                    role.tool_capabilities
                        .iter()
                        .any(|capability| capability == tag)
                })
        {
            declarers.push(module);
        }
    }
    if declarers.len() != 1 {
        let reason = if declarers.is_empty() {
            "no_declarer"
        } else {
            // Multiple declarers must omit the tool item. Recording a refusal for each
            // declarer stops a runner-head refresh from keeping the previously accepted
            // provider's item, which it otherwise does for up to two minutes while a
            // provider is briefly missing from the catalog.
            for module in &declarers {
                observations.insert(
                    (*module).to_owned(),
                    super::provider::ProviderObservation::Refused {
                        stage: "composition",
                        error: if tag == crate::persona::tool_gate::CODEMODE_CAPABILITY {
                            "rule=multiple_codemode_declarers".into()
                        } else {
                            format!("rule=multiple_capability_declarers capability={tag}")
                        },
                    },
                );
            }
            "multiple_declarers"
        };
        log(&format!(
            "[preflight] {omitted_label} reason={reason} capability={tag} declarers={declarers:?}"
        ));
        return None;
    }
    let selected: Vec<_> = modules
        .iter()
        .filter(|module| module["module_id"] == declarers[0])
        .cloned()
        .collect();
    let provider = discover_search_observed(
        preflighter,
        &selected,
        cwd,
        super::plan::SessionKind::Head.role_preset(),
        &[tag],
        refresh,
        observations,
        &mut log,
    )
    .await
    .into_iter()
    .find(|provider| !provider.selected(&[tag]).is_empty());
    if provider.is_none() {
        log(&format!("[preflight] {omitted_label} reason=preflight_unavailable_or_empty capability={tag} provider={}", declarers[0]));
    }
    provider
}

#[cfg(any(test, feature = "test-support"))]
pub fn module_fixture(module: &str, catalog: &Value) -> Value {
    let tools: Vec<_> = catalog["tools"].as_array().into_iter().flatten().map(|tool| {
        json!({
            "name":tool["name"],
            "description":tool["description"].as_str().unwrap_or_default(),
            "schema":tool.get("input_schema").or_else(|| tool.get("schema")).cloned().unwrap_or_else(|| json!({"type":"object"})),
            "execution_mode":"sync",
        })
    }).collect();
    json!({
        "module_id": module,
        "capabilities": {"provides": ["tool-provider/v1"]},
        "roles": [{"role": "tool_provider", "tools": tools}],
    })
}

#[cfg(any(test, feature = "test-support"))]
pub fn search_fixture() -> ProviderCatalog {
    let answer: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/plexus-search-catalog.json"
    ))
    .unwrap();
    ProviderCatalog {
        module: "public-search-provider".into(),
        preset: Some("worker".into()),
        manifest: super::preflight::manifest_from_answer("public-search-provider", &answer)
            .unwrap(),
    }
}

#[cfg(test)]
mod side_by_side_tests;
#[cfg(test)]
mod tests;
