//! Tool skills describe the plan a head's programs follow and live plugin grants.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    path::Path,
};

use cortexkit_role_tool_provider::{capability, catalog::CapabilityGuide, CATALOG_TOOLS};
use prefrontal_core_store::{
    agent_configuration::ConfigurationDelivery, runner_head::RunnerHeadBinding,
    runner_head_typed::ToolDefinitions, AlfonsoCoreStore,
};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use prefrontal_ground::program_step_hooks::{Gap, ProgramStepHooks};

use crate::codemode_scope::LiveProgramTools;
use crate::fetch_plan::{
    head_selection::{
        capability_knowhow_id, capability_text, CatalogPreset, HeadSelection, SelectedCapability,
    },
    plan::composed_tool_names,
    preflight::{Manifest, PreflightPort, Preflighter},
    tool_definitions::input_schema,
};

use crate::knowhow::Skill;

#[cfg(test)]
mod tests;

pub use crate::knowhow::TOOL_SKILL_SOURCE as SOURCE;

pub struct ToolSkillPlan {
    plan: Value,
    selection: HeadSelection,
    /// Capabilities read from the plan's own tools, see [`add_unlisted_capabilities`].
    unlisted: BTreeSet<String>,
    definitions: ToolDefinitions,
}

/// A selection doesn't list every tool of a Fonso. Until somebody changes the Fonso's
/// abilities, it has only the ones that the runner serves, and later it leaves out the
/// modules that nothing was chosen of. Those tools stand in the plan with their
/// capability tags, and their guides must open all the same. Returns the tags this added.
fn add_unlisted_capabilities(plan: &Value, selection: &mut HeadSelection) -> BTreeSet<String> {
    let mut added = BTreeMap::<String, SelectedCapability>::new();
    let providers = plan["composition"]["providers"].as_array();
    for provider in providers.into_iter().flatten() {
        let Some(module) = provider["provider"].as_str() else {
            continue;
        };
        if !selection.runner_providers_only && selection.providers.contains_key(module) {
            continue;
        }
        for tool in provider["tools"].as_array().into_iter().flatten() {
            let Some(name) = tool["name"].as_str() else {
                continue;
            };
            let tags = tool["capabilities"].as_array().into_iter().flatten();
            for tag in tags.filter_map(Value::as_str) {
                if selection.capabilities.contains_key(tag) {
                    continue;
                }
                let capability =
                    added
                        .entry(tag.to_owned())
                        .or_insert_with(|| SelectedCapability {
                            delivery: ConfigurationDelivery::Direct,
                            state: Default::default(),
                            provider: Some(module.to_owned()),
                            tools: BTreeSet::new(),
                            title: None,
                        });
                if capability.provider.as_deref() == Some(module) {
                    capability.tools.insert(name.to_owned());
                }
            }
        }
    }
    let tags = added.keys().cloned().collect();
    selection.capabilities.extend(added);
    tags
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum GuideSource<'a> {
    PlanProvider(&'a str),
    RelayProvider(&'static str),
}

impl<'a> GuideSource<'a> {
    fn for_capability(selected: &'a SelectedCapability) -> Option<Self> {
        if let Some(provider) = selected.relay_guide_provider() {
            Some(Self::RelayProvider(provider))
        } else {
            Some(Self::PlanProvider(selected.provider.as_deref()?))
        }
    }
}

impl ToolSkillPlan {
    pub fn load(
        store: &AlfonsoCoreStore,
        binding: &RunnerHeadBinding,
    ) -> Result<Option<Self>, ErrorBody> {
        let store_error = |error| {
            ErrorBody::new(
                "knowhow_failed",
                format!("Couldn't read which tools this Fonso has, so its tool skills aren't available right now: {error}"),
            )
        };
        // The same read as the program catalog, so a guide never names a tool
        // that programs can't call, or leaves out one the model was told about.
        let followed = store.head_program_plan(binding).map_err(store_error)?;
        let Some(mut selection) = HeadSelection::from_plan(&followed.plan)? else {
            return Ok(None);
        };
        let unlisted = add_unlisted_capabilities(&followed.plan, &mut selection);
        let definitions = store
            .runner_head_tool_snapshot(&binding.agent_id, followed.generation)
            .map_err(store_error)?
            .unwrap_or_default();
        Ok(Some(Self {
            plan: followed.plan,
            selection,
            unlisted,
            definitions,
        }))
    }

    pub fn configured_tag(&self, id: &str) -> Option<&str> {
        self.checked()
            .find_map(|(tag, _)| (capability_knowhow_id(tag) == id).then_some(tag))
    }

    pub fn known_tag(&self, id: &str) -> Option<&str> {
        self.selection
            .capabilities
            .keys()
            .find_map(|tag| (capability_knowhow_id(tag) == id).then_some(tag.as_str()))
            .or_else(|| known_tag(id))
    }

    fn checked(&self) -> impl Iterator<Item = (&str, &SelectedCapability)> {
        self.selection
            .capabilities
            .iter()
            .filter_map(|(tag, capability)| {
                (!tag.starts_with("plugin:") && !capability.tools.is_empty())
                    .then_some((tag.as_str(), capability))
            })
    }

    pub async fn fetch<P: PreflightPort>(
        &self,
        tag: &str,
        preflighter: Option<&Preflighter<P>>,
        root: &Path,
        live_program_tools: impl std::future::Future<Output = Option<LiveProgramTools>>,
    ) -> Option<Skill> {
        let selected = self.selection.capabilities.get(tag)?;
        let manifest = match (GuideSource::for_capability(selected), preflighter) {
            (Some(source), Some(preflighter)) => {
                self.provider_manifest(source, preflighter, root).await
            }
            _ => None,
        };
        let live = if selected.provider.as_deref().is_some_and(|module| {
            selected.tools.iter().any(|name| {
                self.program_only(selected, module, name)
                    && (exact_definition(&self.definitions, module, name).is_none()
                        || self.checked_in_programs(name).is_some())
            })
        }) {
            live_program_tools.await
        } else {
            None
        };
        let call = |name: &str| {
            let left_out = match &live {
                Some(live) => live.left_out.get(name).copied(),
                // Nothing shows that a program could ask the hooks.
                None => self.checked_in_programs(name),
            };
            left_out.map_or(ProgramCall::Example, ProgramCall::LeftOut)
        };
        Some(self.skill(
            tag,
            selected,
            selected.guide(tag, manifest.as_ref()),
            live.as_ref().map(|live| &live.definitions),
            call,
        ))
    }

    pub async fn search_entries<P: PreflightPort>(
        &self,
        preflighter: &Preflighter<P>,
        root: &Path,
    ) -> Vec<Skill> {
        use futures_util::{stream::FuturesUnordered, StreamExt};
        let mut manifests: BTreeMap<_, _> = self
            .checked()
            .filter_map(|(_, selected)| Some((GuideSource::for_capability(selected)?, None)))
            .collect();
        let mut requests: FuturesUnordered<_> = manifests
            .keys()
            .copied()
            .map(|source| async move {
                (
                    source,
                    self.provider_manifest(source, preflighter, root).await,
                )
            })
            .collect();
        while let Some((source, manifest)) = requests.next().await {
            manifests.insert(source, manifest);
        }
        // A search doesn't read what programs can call right now, so an entry
        // of a tool with hooks says neither how to call it nor that it can't be.
        let call = |name: &str| match self.checked_in_programs(name) {
            Some(_) => ProgramCall::Unsaid,
            None => ProgramCall::Example,
        };
        self.checked()
            .filter_map(|(tag, selected)| {
                let manifest = GuideSource::for_capability(selected)
                    .and_then(|source| manifests.get(&source))
                    .and_then(Option::as_ref);
                let guide = selected.guide(tag, manifest);
                // Nobody chose these, so they are worth finding only for their guide.
                let empty = guide.is_none_or(|guide| guide.guide.is_empty());
                (!empty || !self.unlisted.contains(tag))
                    .then(|| self.skill(tag, selected, guide, None, call))
            })
            .collect()
    }

    async fn provider_manifest<P: PreflightPort>(
        &self,
        source: GuideSource<'_>,
        preflighter: &Preflighter<P>,
        root: &Path,
    ) -> Option<Manifest> {
        let provider = match source {
            GuideSource::PlanProvider(provider) => provider,
            GuideSource::RelayProvider(provider) => {
                return preflighter.relay_guide_manifest(provider, root).await;
            }
        };
        let mut catalog = match self.selection.runner_provider_request(provider) {
            Some(catalog) => catalog.clone(),
            None => {
                let item = self.plan["tool_items"]
                    .as_array()?
                    .iter()
                    .find(|item| item["provider"] == provider)?;
                let mut catalog = CatalogPreset::for_tool_guide(item);
                // A provider may add its guides only to a request that names tools.
                let tools: BTreeSet<_> = composed_tool_names(&self.plan, provider).collect();
                if !catalog.params.contains_key("tools")
                    && !tools.is_empty()
                    && preflighter.cache.role_supports(provider, CATALOG_TOOLS)
                {
                    catalog.params.insert("tools".into(), json!(tools));
                    preflighter
                        .cache
                        .omit_unserved_tools(provider, &mut catalog.params);
                }
                catalog
            }
        };
        let preset = catalog.preset.as_deref().unwrap_or_default();
        if !preflighter.cache.omits_unserved_tools(provider) {
            preflighter
                .name_only_served_tools(provider, root, preset, &mut catalog.params)
                .await;
        }
        preflighter
            .guide_manifest(provider, root, preset, &catalog.params)
            .await
    }

    fn program_only(&self, selected: &SelectedCapability, module: &str, name: &str) -> bool {
        selected.delivery != ConfigurationDelivery::Direct
            && !composed_tool_names(&self.plan, module).any(|direct| direct == name)
    }

    /// Why a program can't call the tool unless its executor asks the plan's
    /// hooks, or `None` when no hook keeps it from the tool.
    fn checked_in_programs(&self, name: &str) -> Option<Gap> {
        let Ok(hooks) = ProgramStepHooks::read(&self.plan) else {
            return Some(Gap::Uncheckable);
        };
        [false, true]
            .into_iter()
            .find_map(|executor_asks| hooks.gap(name, executor_asks))
    }

    fn skill(
        &self,
        tag: &str,
        selected: &SelectedCapability,
        guide: Option<&CapabilityGuide>,
        live: Option<&ToolDefinitions>,
        call: impl Fn(&str) -> ProgramCall,
    ) -> Skill {
        let (title, summary) = capability_text(tag, guide);
        let title = if title == tag {
            selected.title.as_deref().unwrap_or(title)
        } else {
            title
        };
        let fields = selected
            .tools
            .iter()
            .map(|name| {
                let module = selected.provider.as_deref()?;
                let program = self.program_only(selected, module, name);
                let (tool, schema) = exact_definition(&self.definitions, module, name)
                    .or_else(|| exact_definition(live.filter(|_| program)?, module, name))?;
                Some(ToolFields {
                    name,
                    tool,
                    schema,
                    call: if program {
                        call(name)
                    } else {
                        ProgramCall::Unsaid
                    },
                })
            })
            .collect::<Option<Vec<_>>>();
        let mut skill = render_skill(
            tag,
            title,
            summary,
            guide,
            fields.as_deref().unwrap_or_default().iter().copied(),
            |tag| self.selection.has_capability(&self.plan, tag),
            false,
        );
        if fields.is_none() {
            skill.keywords.extend(selected.tools.iter().cloned());
            skill
                .body
                .push_str("\n\nThis Fonso's current plan doesn't record these tools' exact fields, so they are left out here. Call the tools as the guide describes.\n");
            for name in &selected.tools {
                let module = selected.provider.as_deref().unwrap_or_default();
                if let ProgramCall::LeftOut(gap) = call(name) {
                    if self.program_only(selected, module, name) {
                        let _ = write!(skill.body, "\n{}\n", gap.guide_message(name));
                    }
                }
            }
        }
        skill
    }
}

fn exact_definition<'a>(
    definitions: &'a ToolDefinitions,
    module: &str,
    name: &str,
) -> Option<(&'a Value, &'a Value)> {
    let tool = definitions
        .get(name)
        .filter(|tool| tool["module"] == module)?;
    Some((tool, input_schema(tool)?))
}

fn plugin_program_tools(manifest: &Manifest) -> impl Iterator<Item = (&str, ToolFields<'_>)> {
    manifest
        .tools
        .iter()
        .zip(&manifest.catalog_tools)
        .filter_map(|(tool, definition)| {
            let mut tags = tool
                .capabilities
                .iter()
                .filter(|tag| tag.starts_with("plugin:"));
            let tag = tags.next()?;
            if tags.next().is_some() || definition["modes"] != json!(["codemode"]) {
                return None;
            }
            Some((
                tag.as_str(),
                ToolFields {
                    name: &tool.name,
                    tool: definition,
                    schema: input_schema(definition)?,
                    call: ProgramCall::Example,
                },
            ))
        })
}

/// A plugin can offer program tools without offering a capability guide.
pub fn has_plugin_program_tool(manifest: &Manifest, tag: &str) -> bool {
    plugin_program_tools(manifest).any(|(tool_tag, _)| tool_tag == tag)
}

/// One skill per granted plugin tag that `manifest` serves. Plexus lists a
/// plugin's tools only to the Fonso holding the grant, so `manifest` must be
/// the catalog read on that Fonso's own scope. Also returns each granted tag
/// that has no skill, with the reason, so the caller can say why a grant went
/// unserved.
pub fn granted_plugin_skills<'a>(
    manifest: &Manifest,
    granted: &'a BTreeSet<String>,
) -> (Vec<Skill>, Vec<(&'a str, &'static str)>) {
    let mut groups = BTreeMap::<_, BTreeMap<_, _>>::new();
    for (tag, tool) in plugin_program_tools(manifest) {
        if granted.contains(tag) {
            groups.entry(tag).or_default().insert(tool.name, tool);
        }
    }
    let mut skills = Vec::new();
    let mut unserved = Vec::new();
    for tag in granted {
        let Some(guide) = manifest.capability_guides.get(tag) else {
            unserved.push((tag.as_str(), "the catalog reply has no capability guide"));
            continue;
        };
        let Some(tools) = groups.remove(tag.as_str()) else {
            unserved.push((
                tag.as_str(),
                "the catalog reply has no program tool with an input schema",
            ));
            continue;
        };
        let (title, summary) = capability_text(tag, Some(guide));
        skills.push(render_skill(
            tag,
            title,
            summary,
            Some(guide),
            tools.into_values(),
            |tag| granted.contains(tag),
            true,
        ));
    }
    (skills, unserved)
}

#[derive(Clone, Copy)]
struct ToolFields<'a> {
    name: &'a str,
    tool: &'a Value,
    schema: &'a Value,
    call: ProgramCall,
}

/// What a guide says about calling a tool from a program.
#[derive(Clone, Copy)]
enum ProgramCall {
    Unsaid,
    Example,
    LeftOut(Gap),
}

fn render_skill<'a>(
    tag: &str,
    title: &str,
    summary: Option<&str>,
    guide: Option<&CapabilityGuide>,
    tools: impl IntoIterator<Item = ToolFields<'a>>,
    has_capability: impl Fn(&str) -> bool,
    plugin: bool,
) -> Skill {
    let summary = crate::knowhow::one_line(summary.unwrap_or_default());
    let mut body = format!("# {title}\n\n{summary}\n");
    if let Some(guide) = guide {
        body.push('\n');
        body.push_str(&guide.compose(has_capability));
    }
    let mut keywords = vec![tag.to_owned()];
    let mut example = None;
    for ToolFields {
        name,
        tool,
        schema,
        call,
    } in tools
    {
        keywords.push(name.to_owned());
        let _ = write!(body, "\n\n## {name}\n\n");
        if plugin || guide.is_none() {
            if let Some(description) = tool["description"].as_str().filter(|s| !s.is_empty()) {
                let _ = write!(body, "{description}\n\n");
            }
        }
        write_fields(&mut body, schema);
        if plugin {
            example.get_or_insert_with(|| codemode_call(name, schema));
        } else {
            match call {
                ProgramCall::Unsaid => {}
                ProgramCall::Example => {
                    let call = codemode_call(name, schema);
                    let _ = write!(body, "\nCall it from a codemode program, with your own values in place of the placeholders:\n```javascript\n{call}\n```\n");
                }
                ProgramCall::LeftOut(gap) => {
                    let _ = write!(body, "\n{}\n", gap.guide_message(name));
                }
            }
        }
    }
    if let Some(call) = example {
        let _ = write!(
            body,
            "\nCall these tools from a codemode program, for example (your own values in place of the placeholders):\n```javascript\n{call}\n```\n"
        );
    }
    Skill {
        id: capability_knowhow_id(tag),
        name: None,
        title: title.into(),
        oneliner: summary,
        keywords,
        body,
        source: SOURCE.into(),
        root: Default::default(),
    }
}

pub fn known_tag(id: &str) -> Option<&'static str> {
    capability::CAPABILITY_INFO.iter().find_map(|info| {
        (info.kind != capability::CapabilityKind::Trait && capability_knowhow_id(info.tag) == id)
            .then_some(info.tag)
    })
}

fn write_fields(body: &mut String, schema: &Value) {
    body.push_str("Fields:\n");
    for (name, field) in properties(schema) {
        let _ = write!(body, "- {name}: {}", field_type(field));
        if let Some(values) = enum_values(field) {
            let _ = write!(body, " (one of: {values})");
        }
        if let Some(default) = field.get("default") {
            let _ = write!(body, " (default {})", field_value(default));
        }
        let min = field["minimum"].as_number();
        let max = field["maximum"].as_number();
        if min.is_some() || max.is_some() {
            let bound = |value: Option<&serde_json::Number>| {
                value.map(ToString::to_string).unwrap_or_default()
            };
            let _ = write!(body, " ({}..{})", bound(min), bound(max));
        }
        if let Some(max) = field["maxItems"].as_u64() {
            let _ = write!(body, " (max {max} items)");
        }
        if let Some(description) = field["description"].as_str() {
            let description = crate::knowhow::one_line(description);
            if !description.is_empty() {
                let _ = write!(body, " — {description}");
            }
        }
        if is_required(schema, name) {
            body.push_str(" (required)");
        }
        body.push('\n');
    }
}

fn properties(schema: &Value) -> impl Iterator<Item = (&String, &Value)> {
    schema["properties"].as_object().into_iter().flatten()
}

fn is_required(schema: &Value, name: &str) -> bool {
    schema["required"]
        .as_array()
        .is_some_and(|keys| keys.iter().any(|key| key == name))
}

fn field_value(value: &Value) -> String {
    match value.as_str() {
        Some(text) if !text.is_empty() && !text.contains(char::is_whitespace) => text.to_owned(),
        _ => value.to_string(),
    }
}

fn enum_values(schema: &Value) -> Option<String> {
    Some(
        schema["enum"]
            .as_array()?
            .iter()
            .map(field_value)
            .collect::<Vec<_>>()
            .join(", "),
    )
}

fn field_type(schema: &Value) -> String {
    fn render_kind(schema: &Value, kind: &str) -> String {
        match kind {
            "object" if schema["properties"].is_object() => {
                let members = properties(schema)
                    .map(|(name, field)| {
                        let required = if is_required(schema, name) { "*" } else { "" };
                        format!("{name}: {}{required}", field_type(field))
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("{{{members}}}")
            }
            "array" if schema["items"].is_object() => {
                let item = &schema["items"];
                match enum_values(item) {
                    Some(values) => format!("[one of: {values}]"),
                    None => format!("[{}]", field_type(item)),
                }
            }
            _ => kind.to_owned(),
        }
    }

    match &schema["type"] {
        Value::String(kind) => render_kind(schema, kind),
        Value::Array(kinds) => kinds
            .iter()
            .filter_map(Value::as_str)
            .map(|kind| render_kind(schema, kind))
            .collect::<Vec<_>>()
            .join(" | "),
        _ if schema["properties"].is_object() => render_kind(schema, "object"),
        _ if schema["items"].is_object() => render_kind(schema, "array"),
        _ => "value".into(),
    }
}

fn codemode_call(name: &str, schema: &Value) -> String {
    let args: Map<_, _> = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|key| {
            let key = key.as_str()?;
            Some((
                key.to_owned(),
                placeholder(&schema["properties"][key], schema, 0),
            ))
        })
        .collect();
    let identifier = |byte: u8| byte.is_ascii_alphabetic() || matches!(byte, b'_' | b'$');
    let access = if name.bytes().next().is_some_and(identifier)
        && name
            .bytes()
            .all(|byte| identifier(byte) || byte.is_ascii_digit())
    {
        format!(".{name}")
    } else {
        format!("[{}]", json!(name))
    };
    format!("await tools{access}({})", Value::Object(args))
}

fn placeholder(schema: &Value, root: &Value, depth: u8) -> Value {
    if depth >= 8 {
        return Value::Null;
    }
    if let Some(value) = schema.get("const").or_else(|| schema["enum"].get(0)) {
        return value.clone();
    }
    let candidate = schema["$ref"]
        .as_str()
        .and_then(|path| path.strip_prefix('#'))
        .and_then(|path| root.pointer(path))
        .or_else(|| schema["anyOf"].get(0))
        .or_else(|| schema["oneOf"].get(0));
    if let Some(candidate) = candidate {
        return placeholder(candidate, root, depth + 1);
    }
    let kind = schema["type"].as_str().or_else(|| {
        schema["type"]
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .find(|kind| *kind != "null")
    });
    match kind {
        Some("string") => json!("<text>"),
        Some("integer" | "number") => json!(0),
        Some("boolean") => json!(false),
        Some("array") => json!([]),
        Some("object") => json!({}),
        _ => Value::Null,
    }
}
