use std::{
    borrow::Cow,
    collections::btree_map::Entry,
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use cortexkit_role_tool_provider::{capability, catalog::CapabilityGuide};
use prefrontal_core_store::{
    agent_configuration::ConfigurationDelivery, runner_head::RunnerHeadBinding, AlfonsoCoreStore,
    CoreStoreError,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use crate::{
    forwarding_provider::ForwardingTool,
    persona::tool_gate::CODEMODE_CAPABILITY,
    runner_head_tools::{CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER},
};

use super::preflight::{Manifest, PreflightPort, Preflighter};

pub const PARAM: &str = "head_selection";

pub fn applied_head_plan<'a>(
    store: &AlfonsoCoreStore,
    binding: &'a RunnerHeadBinding,
) -> Result<Cow<'a, Value>, CoreStoreError> {
    applied_head_plan_generation(store, binding).map(|(plan, _)| plan)
}

pub fn applied_head_plan_generation<'a>(
    store: &AlfonsoCoreStore,
    binding: &'a RunnerHeadBinding,
) -> Result<(Cow<'a, Value>, i64), CoreStoreError> {
    let state = store.typed_runner_head_for(binding)?;
    if let Some(generation) = state.and_then(|head| head.state.applied_ref) {
        if let Some(key) = store
            .typed_runner_head_journal(&binding.agent_id, generation)?
            .and_then(|row| row.plan_key)
        {
            if let Some(plan) = store.runner_head_plan_comparison_body(&key)? {
                return Ok((Cow::Owned(plan), generation));
            }
        }
    }
    Ok((Cow::Borrowed(&binding.plan), 0))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadSelection {
    version: u8,
    pub capabilities: BTreeMap<String, SelectedCapability>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub providers: BTreeMap<String, CatalogPreset>,
    /// Program-only tools selected by local assignments, not persona choices.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mail: BTreeMap<String, String>,
    /// A skill's knowhow key, and its [`skill_pin_text`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pinned_skills: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pinned_plugins: BTreeMap<String, String>,
    /// Applying only the runner-served providers' defaults must not filter
    /// other modules out of an otherwise unconfigured head's program catalog.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub runner_providers_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogPreset {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub params: Map<String, Value>,
}

impl CatalogPreset {
    pub fn from_item(item: &super::plan::PlanItem) -> Self {
        Self {
            preset: item.preset.clone(),
            params: item.params.clone(),
        }
    }

    pub fn from_plan_item(item: &Value) -> Self {
        let mut catalog = Self::for_tool_guide(item);
        super::preflight::remove_tools_param(&mut catalog.params);
        catalog
    }

    pub fn for_tool_guide(item: &Value) -> Self {
        let mut catalog = Self::from_wire_item(item);
        // Keep the plan's negotiated tool selection, but include pinned and
        // search tools so the provider can attach their guides too.
        catalog.params.remove("direct");
        catalog
    }

    pub fn from_wire_item(item: &Value) -> Self {
        Self {
            preset: item["preset"].as_str().map(str::to_owned),
            params: item["params"].as_object().cloned().unwrap_or_default(),
        }
    }

    pub fn request(&self) -> Value {
        let mut request = json!({"params": self.params});
        if let Some(preset) = &self.preset {
            request["preset"] = json!(preset);
        }
        request
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedCapability {
    pub delivery: ConfigurationDelivery,
    #[serde(default, skip_serializing_if = "CapabilityState::is_served")]
    pub state: CapabilityState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub tools: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

impl SelectedCapability {
    pub fn relay_guide_provider(&self) -> Option<&'static str> {
        if !self
            .provider
            .as_deref()
            .is_some_and(prefrontal_core::is_self)
        {
            return None;
        }
        let mut providers = self
            .tools
            .iter()
            .map(|name| ForwardingTool::from_name(name).and_then(ForwardingTool::relay_provider));
        let provider = providers.next()??;
        // A capability spanning different owners has no single upstream guide.
        providers
            .all(|other| other == Some(provider))
            .then_some(provider)
    }

    pub fn guide<'a>(
        &self,
        tag: &str,
        manifest: Option<&'a Manifest>,
    ) -> Option<&'a CapabilityGuide> {
        let guides = &manifest?.capability_guides;
        guides.get(tag).or_else(|| {
            self.relay_guide_provider()?;
            // The relay can advertise a generic tag beside a provider-specific
            // tag for the same tool. The provider may only document one of them.
            self.tools
                .iter()
                .filter_map(|name| ForwardingTool::from_name(name))
                .map(ForwardingTool::capabilities)
                .filter(|tags| tags.contains(&tag))
                .flatten()
                .find_map(|alias| guides.get(alias))
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityState {
    #[default]
    Served,
    NeedsSetup,
    ProviderMissing,
    ProviderDown,
    CatalogUnavailable,
}

impl CapabilityState {
    fn is_served(&self) -> bool {
        *self == Self::Served
    }
}

impl Default for HeadSelection {
    fn default() -> Self {
        Self {
            version: 1,
            capabilities: BTreeMap::new(),
            providers: BTreeMap::new(),
            mail: BTreeMap::new(),
            pinned_skills: BTreeMap::new(),
            pinned_plugins: BTreeMap::new(),
            runner_providers_only: false,
        }
    }
}

impl HeadSelection {
    pub fn parse(value: Option<&Value>) -> Result<Option<Self>, ErrorBody> {
        let Some(value) = value else { return Ok(None) };
        let selection: Self = serde_json::from_value(value.clone())
            .map_err(|error| ErrorBody::new("invalid_head_selection", error.to_string()))?;
        if selection.version != 1 {
            return Err(ErrorBody::new(
                "invalid_head_selection",
                "This head's plan records its tool selection in a format this build doesn't read; update prefrontal.",
            ));
        }
        Ok(Some(selection))
    }

    pub fn from_plan(plan: &Value) -> Result<Option<Self>, ErrorBody> {
        let item = plan["system_text_items"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|item| {
                item["provider"]
                    .as_str()
                    .is_some_and(|module| prefrontal_core::is_self(&module))
            });
        Self::parse(item.and_then(|item| item["params"].get(PARAM)))
    }

    pub fn contains_tool(&self, module: &str, name: &str) -> bool {
        (self.providers.contains_key(module) && magic_context_required(module, name))
            || self.capabilities.values().any(|entry| {
                entry.provider.as_deref() == Some(module) && entry.tools.contains(name)
            })
    }

    pub fn runner_provider_request(&self, module: &str) -> Option<&CatalogPreset> {
        let selection = self.providers.get(module)?;
        // Older selections omitted both filters and used the runner's fetch
        // for programs. Do not treat those selections as exact requests.
        let filter = match module {
            CEREBELLUM_HEAD_PROVIDER => "direct",
            PLEXUS_HEAD_PROVIDER => "tools",
            _ => return None,
        };
        selection.params.contains_key(filter).then_some(selection)
    }

    pub fn has_capability(&self, plan: &Value, tag: &str) -> bool {
        self.capabilities
            .get(tag)
            .is_some_and(|item| !item.tools.is_empty())
            // Codemode can already be in the head's direct tools without an
            // explicit capability selection.
            || (tag == CODEMODE_CAPABILITY
                && plan["composition"]["providers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|provider| provider["tools"].as_array())
                    .flatten()
                    .filter_map(|tool| tool["capabilities"].as_array())
                    .flatten()
                    .any(|capability| capability == tag))
    }

    pub fn render_capabilities(&self) -> BTreeMap<String, Value> {
        self.capabilities
            .iter()
            .map(|(tag, item)| {
                (
                    tag.clone(),
                    json!({
                    "state": item.state,
                            "delivery": item.delivery,
                            "tools": item.tools,
                        }),
                )
            })
            .collect()
    }

    pub async fn resolve_relay_pin_titles<P: PreflightPort>(
        &mut self,
        preflighter: &Preflighter<P>,
        root: &Path,
    ) {
        let mut manifests = BTreeMap::new();
        for (tag, item) in &mut self.capabilities {
            if item.delivery != ConfigurationDelivery::Pinned {
                continue;
            }
            let Some(provider) = item.relay_guide_provider() else {
                continue;
            };
            let manifest = match manifests.entry(provider) {
                Entry::Vacant(entry) => {
                    entry.insert(preflighter.relay_guide_manifest(provider, root).await)
                }
                Entry::Occupied(entry) => entry.into_mut(),
            };
            if let Some(title) = item
                .guide(tag, manifest.as_ref())
                .and_then(|guide| guide.title.as_ref())
            {
                item.title = Some(title.clone());
            }
        }
    }

    pub fn append_pins(&self, text: &mut String) {
        self.append_pins_with_tools(text, |_| true);
    }

    pub fn append_pins_with_tools(&self, text: &mut String, served: impl Fn(&str) -> bool + Copy) {
        use super::head_text_tools::HeadText;
        for (tag, item) in &self.capabilities {
            if item.delivery == ConfigurationDelivery::Pinned && !item.tools.is_empty() {
                append_pinned_line(
                    text,
                    &HeadText::CapabilityPin.when_available(served, || format!(
                        "- {}: read knowhow(id=\"{}\") before using it, then call its tools from a codemode program.",
                        item.title.as_deref().unwrap_or(tag),
                        capability_knowhow_id(tag),
                    )),
                );
            }
        }
        for (id, pin) in &self.pinned_skills {
            append_pinned_line(
                text,
                &HeadText::SkillPin.when_available(served, || match pin.split_once('\n') {
                    Some((title, description)) => format!(
                        "- {title}: {description} Read knowhow(id=\"{id}\") before such work."
                    ),
                    // Also every pin of a plan from before 0.1.15.
                    None => {
                        format!("- {pin}: read knowhow(id=\"{id}\") when the task calls for it.")
                    }
                }),
            );
        }
        for (id, title) in &self.pinned_plugins {
            append_pinned_line(
                text,
                &HeadText::CapabilityPin.when_available(served, || {
                    format!("- {title}: read knowhow(id=\"{id}\") before using it, then call its tools from a codemode program.")
                }),
            );
        }
    }
}

pub fn runner_provider_tools<'a>(
    plan: &'a Value,
    selection: Option<&'a HeadSelection>,
    module: &str,
) -> BTreeSet<&'a str> {
    let mut names: BTreeSet<_> = super::plan::composed_tool_names(plan, module).collect();
    if let Some(selection) =
        selection.filter(|selection| selection.runner_provider_request(module).is_some())
    {
        names.extend(
            selection
                .capabilities
                .values()
                .filter(|item| item.provider.as_deref() == Some(module))
                .flat_map(|item| item.tools.iter().map(String::as_str)),
        );
    }
    names
}

pub fn runner_plexus_search_capabilities<'a>(
    plan: &'a Value,
    selection: Option<&'a HeadSelection>,
) -> BTreeSet<&'a str> {
    use crate::runner_head_tools::is_plexus_head_search_capability;

    let selected =
        selection.and_then(|selection| selection.runner_provider_request(PLEXUS_HEAD_PROVIDER));
    let selected = selected.and_then(|preset| preset.params.get("capabilities"));
    super::plan::composed_tools(plan, PLEXUS_HEAD_PROVIDER)
        .filter_map(|tool| tool["capabilities"].as_array())
        .flatten()
        .chain(selected.and_then(Value::as_array).into_iter().flatten())
        .filter_map(Value::as_str)
        .filter(|tag| is_plexus_head_search_capability(tag))
        .collect()
}

pub fn capability_knowhow_id(tag: &str) -> String {
    let mut id = String::from("tool-");
    for character in tag.chars() {
        if character.is_ascii_alphanumeric() {
            id.push(character.to_ascii_lowercase());
        } else if !id.ends_with('-') {
            id.push('-');
        }
    }
    id.trim_end_matches('-').to_owned()
}

/// What a plan keeps of a pinned skill: its title, and on a second line the
/// description by which the model decides when to read the skill. The Agent
/// Skills format allows a description 1,024 characters.
pub fn skill_pin_text(title: &str, description: &str) -> String {
    const LIMIT: usize = 1024;
    let one_line = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    let (title, mut description) = (one_line(title), one_line(description));
    if description.is_empty() || description == title {
        return title;
    }
    if let Some((end, _)) = description.char_indices().nth(LIMIT) {
        description.truncate(end);
        description.push('…');
    } else if !description.ends_with(['.', '!', '?', '…']) {
        description.push('.');
    }
    format!("{title}\n{description}")
}

fn append_pinned_line(text: &mut String, line: &str) {
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(line);
    text.push('\n');
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_pinned_skill_says_what_it_is_for() {
        use super::{skill_pin_text, HeadSelection};
        let line = |pin: String| {
            let mut selection = HeadSelection::default();
            selection
                .pinned_skills
                .insert("better-microcopy".into(), pin);
            let mut text = String::new();
            selection.append_pins(&mut text);
            text
        };
        assert_eq!(
            line(skill_pin_text(
                "Better microcopy",
                "Write or review UI text.\n  Exclude general prose"
            )),
            "\n- Better microcopy: Write or review UI text. Exclude general prose. Read knowhow(id=\"better-microcopy\") before such work.\n"
        );
        // A skill without a description, and a plan from before descriptions were kept.
        for description in ["", " ", "Better microcopy"] {
            assert_eq!(
                line(skill_pin_text("Better microcopy", description)),
                "\n- Better microcopy: read knowhow(id=\"better-microcopy\") when the task calls for it.\n"
            );
        }
        let long = skill_pin_text("T", &"é".repeat(2000));
        assert_eq!(long.chars().count(), "T\n…".chars().count() + 1024);
    }

    #[test]
    fn capability_knowhow_ids_are_stable_across_provider_titles() {
        let public = super::capability_knowhow_id("browser.use/v1");
        let namespaced = super::capability_knowhow_id("magic-context:history.expand/v1");
        assert_eq!(public, "tool-browser-use-v1");
        assert_eq!(namespaced, "tool-magic-context-history-expand-v1");
        assert_ne!(public, namespaced);
    }
}

pub fn capability_text<'a>(
    tag: &'a str,
    guide: Option<&'a CapabilityGuide>,
) -> (&'a str, Option<&'a str>) {
    if let Some(info) = capability::info(tag) {
        (info.title, Some(info.summary))
    } else if let Some((title, summary)) = crate::runner_head_tools::capability_text(tag) {
        (title, Some(summary))
    } else if let Some(guide) = guide.filter(|_| tag.contains(':')) {
        (
            guide.title.as_deref().unwrap_or(tag),
            guide.summary.as_deref(),
        )
    } else {
        (tag, None)
    }
}

pub fn magic_context_required(module: &str, tool: &str) -> bool {
    module == "magic-context" && matches!(tool, "ctx_expand" | "ctx_search" | "ctx_note")
}
