use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_tool_provider::catalog::CapabilityGuide;
pub(super) use prefrontal_base::fetch_plan::head_selection::CapabilityState as State;
use prefrontal_base::fetch_plan::head_selection::{capability_text, magic_context_required};
use prefrontal_base::fetch_plan::head_tool_groups;
use prefrontal_base::fetch_plan::required::Unserved;
use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaNeed, SkillDelivery};
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ConfigurationDelivery, ConfigurationItemChange, ConfigurationItemKind,
};
use prefrontal_core_store::catalog_flow::mapped_id;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

#[cfg(test)]
mod candidate_tools_tests;
mod catalog_skill;
#[cfg(test)]
mod flow_tests;
mod head_tools;
mod selection;

#[cfg(test)]
pub(super) use catalog_skill::ServedSkill;
pub(super) use catalog_skill::{is_catalog, CatalogItem, CatalogSkills, Delivery};
pub(super) use head_tools::{declares_head_tool_row, page_capabilities};

use super::{refusal, PersonaLists, RequestedChange, RequestedDelivery};
use ConfigurationDelivery::{Direct, Pinned, Search};
use ConfigurationItemKind::{Capability, Flow, Skill};

const DIRECT_ONLY: &[ConfigurationDelivery] = &[Direct];
const CAPABILITY_DELIVERIES: &[ConfigurationDelivery] = &[Direct, Pinned, Search];
// A tool that only works in code programs can't be one of the normal tools.
const PROGRAM_DELIVERIES: &[ConfigurationDelivery] = &[Pinned, Search];
const PINNED_ONLY: &[ConfigurationDelivery] = &[Pinned];
const SKILL_DELIVERIES: &[ConfigurationDelivery] = &[Pinned, Search];
// Keep accepting legacy flow settings until the desktop and phone apps stop sending them.
const REFUSE_FLOW_SETTINGS: bool = false;
const FLOW_SETTINGS_REFUSED: &str =
    "An automation's settings can't be changed here. Send only `checked` for it; its settings come from the persona.";

pub(super) struct Tool {
    pub name: String,
    pub codemode: bool,
    /// The model can call it as a normal tool, not only from a code program.
    pub classic: bool,
}

pub(super) struct Candidate {
    pub tools: Vec<Tool>,
    pub state: State,
    pub can_defer: bool,
    pub guide: Option<CapabilityGuide>,
}

pub(super) struct FlowInfo {
    pub title: Option<String>,
    pub summary: Option<String>,
    pub modules: Vec<String>,
    pub runs: Option<FlowRuns>,
    pub template: bool,
    pub state: State,
}

#[derive(Default)]
pub(super) struct CatalogFlowText {
    pub title: Option<String>,
    pub summary: Option<String>,
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum FlowRuns {
    Automatic,
    OnDemand,
}

pub(super) type AppliedCapabilities = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;

#[derive(Default)]
pub(super) struct Inventory {
    pub capabilities: BTreeMap<String, BTreeMap<String, Candidate>>,
    pub capability_aliases: BTreeMap<String, BTreeSet<String>>,
    pub capability_guides: BTreeMap<String, BTreeMap<String, CapabilityGuide>>,
    pub preferred: BTreeMap<String, String>,
    pub flows: BTreeMap<String, FlowInfo>,
    pub installed_catalog_flows: BTreeMap<String, CatalogFlowText>,
    pub persona_flow_ids: BTreeMap<String, Vec<String>>,
    pub disabled_persona_flows: BTreeSet<String>,
    pub catalog_flow_provider: Option<State>,
    pub catalog_flow_status: prefrontal_core_store::catalog_flow::Statuses,
    pub flow_edits_blocked: bool,
    pub pending_flow_edits: BTreeSet<String>,
    pub hidden_legacy_flows: BTreeSet<String>,
    /// Packages that run because an ability is on, with that ability. The
    /// ability page decides them, so they can't be changed here.
    pub ability_flows: BTreeMap<String, String>,
    pub hidden_catalog_flow_editions: BTreeSet<String>,
    /// Non-catalog skills (file and `tool-*` skills) by id, with their titles.
    pub skills: BTreeMap<String, Option<String>>,
    /// Catalog skills served by the published install projection.
    pub catalog: CatalogSkills,
    pub codemode: bool,
    pub applied_capabilities: Option<AppliedCapabilities>,
    pub grandfathered_capabilities: AppliedCapabilities,
    /// Modules that can't be asked for single tools and aren't in this
    /// Fonso's plan. A plan leaves their tools out, so the page doesn't offer
    /// them.
    pub all_or_nothing: BTreeSet<String>,
    /// For each mandatory capability, whether hooks in the plan meet it, or why
    /// it is unmet when no tool does.
    pub without_tools: BTreeMap<String, Result<(), Unserved>>,
}

// Notices on a catalog skill row: pinned past the 200-pin limit, listed by the
// persona but not installed here, or installed at a version that was blocked.
const OVER_LIMIT_NOTICE: &str = "Past the 200-pin limit, so it's offered through search.";
const NOT_INSTALLED_NOTICE: &str = "Not installed on this computer.";
const BLOCKED_NOTICE: &str = "This version was withdrawn, so it's switched off.";

struct Item<'a> {
    kind: ConfigurationItemKind,
    id: &'a str,
    need: PersonaNeed,
    default_delivery: Option<ConfigurationDelivery>,
    other: bool,
}

#[cfg(test)]
mod catalog_tests {
    use super::*;

    #[test]
    fn runner_head_capability_accepts_current_and_stored_tags() {
        assert!(core_head_capability(
            prefrontal_base::runner_head_tools::CAPABILITY
        ));
        assert!(core_head_capability(prefrontal_core::module_name!(
            ":runner-head-tools/v1"
        )));
    }

    #[test]
    fn catalog_skill_is_only_in_head_selection_when_pinned() {
        let id = "@example/hello-skill";
        let mut inventory = Inventory::default();
        inventory.catalog.add_test_package(
            id.into(),
            ServedSkill {
                standalone: true,
                ..Default::default()
            },
        );
        let mut choice = Item {
            kind: Skill,
            id,
            need: PersonaNeed::Recommended,
            default_delivery: None,
            other: true,
        }
        .defaults();
        assert!(choice.checked);
        choice.delivery = Some(Search);
        let lists = PersonaLists::default();
        let selection = inventory
            .head_selection(&lists, std::slice::from_ref(&choice))
            .unwrap();
        assert!(selection.pinned_skills.is_empty());

        choice.delivery = Some(Pinned);
        let selection = inventory.head_selection(&lists, &[choice]).unwrap();
        assert!(selection.pinned_skills.contains_key(id));
    }

    #[test]
    fn catalog_flow_items_hide_only_classified_legacy_rows() {
        let mut inventory = Inventory {
            hidden_legacy_flows: BTreeSet::from(["example--unresolved".to_owned()]),
            catalog_flow_provider: Some(State::NeedsSetup),
            ..Inventory::default()
        };
        inventory.flows.insert(
            "example--template".into(),
            FlowInfo {
                title: Some("A real template".into()),
                summary: None,
                modules: vec![],
                runs: Some(FlowRuns::OnDemand),
                template: true,
                state: State::Served,
            },
        );
        inventory.catalog_flow_status.desired.insert(
            "@example/copy".into(),
            prefrontal_core_store::catalog_flow::Status {
                state: Some("pending".into()),
                card_id: Some("card-1".into()),
                ..Default::default()
            },
        );
        let stored = ["example--unresolved", "example--template", "@example/copy"].map(|id| {
            Item {
                kind: Flow,
                id,
                need: PersonaNeed::Recommended,
                default_delivery: None,
                other: false,
            }
            .defaults()
        });
        let reply = inventory.read(&PersonaLists::default(), &stored);
        let listed = reply["flows"].as_array().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0]["package"], "@example/copy");
        assert_eq!(
            listed[0]["ensure"],
            json!({"state":"pending","card_id":"card-1"})
        );
        let other = reply["other"]["flows"].as_array().unwrap();
        assert_eq!(other.len(), 1);
        assert_eq!(other[0]["package"], "example--template");
        assert_eq!(other[0]["title"], "A real template");
        assert_eq!(other[0]["checked"], true);
    }
}

impl Item<'_> {
    fn locked(&self) -> bool {
        self.need == PersonaNeed::Mandatory
    }

    fn defaults(&self) -> AgentConfigurationItem {
        AgentConfigurationItem {
            kind: self.kind,
            item_id: self.id.to_owned(),
            incarnation: None,
            checked: self.need != PersonaNeed::Optional,
            delivery: None,
            served_by: None,
            unticked_tools: None,
            settings: None,
        }
    }

    fn choice(&self, stored: &[AgentConfigurationItem]) -> AgentConfigurationItem {
        let mut choice = stored
            .iter()
            .find(|saved| saved.kind == self.kind && saved.item_id == self.id)
            .cloned()
            .unwrap_or_else(|| self.defaults());
        if self.locked() {
            choice.checked = true;
            choice.delivery = None;
            choice.unticked_tools = None;
        }
        choice
    }
}

fn items<'a>(
    lists: &'a PersonaLists,
    inventory: &'a Inventory,
    stored: &'a [AgentConfigurationItem],
) -> Vec<Item<'a>> {
    let mut items: Vec<_> = lists
        .capabilities
        .iter()
        .map(|item| Item {
            kind: Capability,
            id: &item.capability,
            need: item.need,
            default_delivery: Some(match item.default_delivery {
                CapabilityDelivery::Direct => Direct,
                CapabilityDelivery::Pinned => Pinned,
                CapabilityDelivery::Search => Search,
            }),
            other: false,
        })
        .chain(lists.flows.iter().map(|item| Item {
            kind: Flow,
            id: &item.package,
            need: item.need,
            default_delivery: None,
            other: false,
        }))
        .chain(lists.catalog_flows.iter().map(|item| Item {
            kind: Flow,
            id: &item.package,
            need: match item.need {
                prefrontal_core_store::catalog_flow::Need::Mandatory => PersonaNeed::Mandatory,
                prefrontal_core_store::catalog_flow::Need::Recommended => PersonaNeed::Recommended,
                prefrontal_core_store::catalog_flow::Need::Optional => PersonaNeed::Optional,
            },
            default_delivery: None,
            other: false,
        }))
        .chain(lists.skills.iter().map(|item| Item {
            kind: Skill,
            id: &item.skill,
            need: item.need,
            default_delivery: Some(match item.default_delivery {
                SkillDelivery::Pinned => Pinned,
                SkillDelivery::Search => Search,
            }),
            other: false,
        }))
        .collect();
    let other = [
        (
            Capability,
            inventory
                .capabilities
                .iter()
                .filter(|(_, providers)| {
                    providers.iter().any(|(module, candidate)| {
                        candidate.state != State::ProviderMissing
                            && !inventory.all_or_nothing.contains(module)
                    })
                })
                .map(|(tag, _)| tag)
                .collect::<Vec<_>>(),
        ),
        (
            Flow,
            inventory
                .flows
                .keys()
                .chain(inventory.installed_catalog_flows.keys())
                .chain(inventory.ability_flows.keys())
                .collect(),
        ),
        (
            Skill,
            inventory
                .skills
                .keys()
                .chain(
                    inventory
                        .catalog
                        .served
                        .iter()
                        .filter(|(_, skill)| skill.standalone)
                        .map(|(id, _)| id),
                )
                .collect(),
        ),
    ]
    .into_iter()
    .flat_map(|(kind, ids)| ids.into_iter().map(move |id| (kind, id)))
    // A stored catalog skill row the Alfonso can't reach (dormant, or its
    // package not served) is kept but is not an item.
    .chain(
        stored
            .iter()
            .filter(|item| item.kind != Skill)
            .map(|item| (item.kind, &item.item_id)),
    );
    for (kind, id) in other {
        if kind == Capability
            && !lists.embedded_capability_defaults.is_empty()
            && core_head_capability(id)
        {
            continue;
        }
        if !items.iter().any(|item| item.kind == kind && item.id == id) {
            items.push(Item {
                kind,
                id,
                need: PersonaNeed::Optional,
                default_delivery: None,
                other: kind != Flow
                    || !is_catalog(id)
                    || inventory.installed_catalog_flows.contains_key(id),
            });
        }
    }
    items.retain(|item| {
        item.kind != Capability || item.id != prefrontal_base::fetch_plan::mail::CAPABILITY
    });
    items
}

pub(super) fn mandatory_flows(lists: &PersonaLists) -> BTreeSet<String> {
    let inventory = Inventory::default();
    let mut seen = BTreeSet::new();
    items(lists, &inventory, &[])
        .into_iter()
        .filter(|item| item.kind == Flow && seen.insert(item.id))
        .filter(|item| item.locked())
        .map(|item| item.id.to_owned())
        .collect()
}

fn page_items<'a>(
    lists: &'a PersonaLists,
    inventory: &'a Inventory,
    stored: &'a [AgentConfigurationItem],
    covered: &BTreeMap<&str, &str>,
) -> Vec<Item<'a>> {
    let mut items = items(lists, inventory, stored);
    // Core head tools are not optional, including for catalog personas that
    // don't have embedded capability defaults.
    items.retain(|item| {
        item.kind != Capability
            || !item.other
            || !(core_head_capability(item.id) || covered.contains_key(item.id))
    });
    items
}

fn core_head_capability(tag: &str) -> bool {
    head_tool_groups::is_prefrontal_tag(tag)
        || tag.split_once(':').is_some_and(|(module, name)| {
            prefrontal_core::is_self(module)
                && matches!(
                    name,
                    "runner_head_tools/v1"
                        | "runner-head-tools/v1"
                        | "inbox/v1"
                        | "knowhow.read/v1"
                        | "review/v1"
                        | "sidekick.research/v1"
                )
        })
}

struct Projected<'a> {
    module: Option<&'a str>,
    candidate: Option<&'a Candidate>,
    deliveries: &'static [ConfigurationDelivery],
    delivery: Option<ConfigurationDelivery>,
    magic_context_locked: bool,
}

impl Inventory {
    pub(super) fn alias_groups(&self, tag: &str) -> Option<&BTreeSet<String>> {
        // A provider tag can still be a group for a different tool that does
        // not claim an activity. Only suppress aliases with no tools of their own.
        if self.capabilities.get(tag).is_some_and(|providers| {
            providers
                .values()
                .any(|candidate| !candidate.tools.is_empty())
        }) {
            return None;
        }
        self.capability_aliases.get(tag)
    }

    pub(super) fn alias_target(&self, tag: &str) -> Option<&str> {
        let groups = self.alias_groups(tag)?;
        let (_, suffix) = tag.split_once(':')?;
        groups
            .get(suffix)
            .or_else(|| (groups.len() == 1).then_some(groups.first()).flatten())
            .map(String::as_str)
    }

    fn page_lists<'a>(&self, lists: &'a PersonaLists) -> Cow<'a, PersonaLists> {
        let head_capabilities = head_tools::page_capabilities(lists);
        if head_capabilities.is_none()
            && !lists
                .capabilities
                .iter()
                .any(|item| self.alias_groups(&item.capability).is_some())
        {
            return Cow::Borrowed(lists);
        }
        let mut page = lists.clone();
        if let Some(capabilities) = head_capabilities {
            page.capabilities = capabilities;
        }
        page.capabilities.retain_mut(|item| {
            let tag = &item.capability;
            if self.alias_groups(tag).is_none() {
                return true;
            }
            let Some(common) = self.alias_target(tag) else {
                page.embedded_capability_defaults.remove(tag);
                return false;
            };
            if lists
                .capabilities
                .iter()
                .any(|item| item.capability == common)
            {
                page.embedded_capability_defaults.remove(tag);
                return false;
            }
            if page.embedded_capability_defaults.remove(tag) {
                page.embedded_capability_defaults.insert(common.into());
            }
            item.capability = common.into();
            true
        });
        let mut seen = BTreeSet::new();
        page.capabilities
            .retain(|item| seen.insert(item.capability.clone()));
        Cow::Owned(page)
    }

    fn covered_capabilities<'a>(
        &'a self,
        lists: &'a PersonaLists,
        stored: &[AgentConfigurationItem],
    ) -> BTreeMap<&'a str, &'a str> {
        self.capabilities
            .iter()
            .filter_map(|(tag, providers)| {
                if core_head_capability(tag)
                    || providers.is_empty()
                    || lists
                        .capabilities
                        .iter()
                        .any(|item| item.capability == *tag)
                    || stored.iter().any(|item| {
                        item.kind == Capability
                            && item.item_id == *tag
                            && item
                                .served_by
                                .as_ref()
                                .is_some_and(|module| !providers.contains_key(module))
                    })
                {
                    return None;
                }
                // Require one listed group to cover every provider's tools.
                // A failed catalog read with no tool names doesn't prove coverage.
                let covering = lists.capabilities.iter().find(|item| {
                    if head_tools::native_group(lists, &item.capability) {
                        return false;
                    }
                    let Some(listed) = self.capabilities.get(&item.capability) else {
                        return false;
                    };
                    providers.iter().all(|(module, candidate)| {
                        !candidate.tools.is_empty()
                            && listed.get(module).is_some_and(|target| {
                                candidate.tools.iter().all(|tool| {
                                    target.tools.iter().any(|listed| listed.name == tool.name)
                                })
                            })
                    })
                })?;
                Some((tag.as_str(), covering.capability.as_str()))
            })
            .collect()
    }

    fn visible_choices(
        &self,
        stored: &[AgentConfigurationItem],
        covered: &BTreeMap<&str, &str>,
    ) -> Vec<AgentConfigurationItem> {
        let mut choices: Vec<_> = stored
            .iter()
            .filter(|item| item.kind != Flow || !self.hidden_legacy_flows.contains(&item.item_id))
            .filter(|item| {
                item.kind != Capability
                    || (self.alias_groups(&item.item_id).is_none()
                        && !covered.contains_key(item.item_id.as_str()))
            })
            .cloned()
            .collect();
        for item in stored.iter().filter(|item| item.kind == Capability) {
            if let Some(common) = covered
                .get(item.item_id.as_str())
                .copied()
                .or_else(|| self.alias_target(&item.item_id))
            {
                if !choices
                    .iter()
                    .any(|choice| choice.kind == Capability && choice.item_id == common)
                {
                    choices.push(AgentConfigurationItem {
                        item_id: common.into(),
                        ..item.clone()
                    });
                }
            }
        }
        choices
    }

    fn capability<'a>(
        &'a self,
        id: &str,
        choice: &'a AgentConfigurationItem,
    ) -> (Option<&'a str>, Option<&'a Candidate>) {
        let candidates = self.capabilities.get(id);
        let module = choice
            .served_by
            .as_deref()
            .or_else(|| self.preferred.get(id).map(String::as_str))
            .or_else(|| {
                candidates?
                    .iter()
                    .find(|(_, candidate)| candidate.state != State::ProviderMissing)
                    .map(|(module, _)| module.as_str())
            });
        (module, candidates.and_then(|rows| rows.get(module?)))
    }

    fn project<'a>(&'a self, item: &Item<'_>, choice: &'a AgentConfigurationItem) -> Projected<'a> {
        let (module, candidate) = if item.kind == Capability {
            self.capability(item.id, choice)
        } else {
            (None, None)
        };
        let magic_context_locked = module.zip(candidate).is_some_and(|(module, candidate)| {
            candidate
                .tools
                .iter()
                .any(|tool| magic_context_required(module, &tool.name))
        });
        let deliveries = match item.kind {
            Capability
                if item.locked()
                    || magic_context_locked
                    || (candidate.is_none()
                        && super::plan::runner_capability_group(item.id).is_some())
                    || candidate.is_some_and(|candidate| {
                        !candidate.can_defer || candidate.tools.iter().any(|tool| !tool.codemode)
                    }) =>
            {
                DIRECT_ONLY
            }
            Capability
                if candidate.is_some_and(|candidate| {
                    !candidate.tools.is_empty() && candidate.tools.iter().all(|tool| !tool.classic)
                }) =>
            {
                PROGRAM_DELIVERIES
            }
            Capability => CAPABILITY_DELIVERIES,
            Flow => &[],
            Skill if item.locked() => PINNED_ONLY,
            Skill => SKILL_DELIVERIES,
            ConfigurationItemKind::Plugin => &[],
        };
        let delivery = if magic_context_locked {
            Some(Direct)
        } else if deliveries == PROGRAM_DELIVERIES {
            // Direct was saved before the page stopped offering it.
            choice.delivery.filter(|delivery| *delivery != Direct)
        } else {
            choice.delivery
        }
        .or_else(|| {
            item.default_delivery
                .filter(|default| deliveries.contains(default))
                .or_else(|| deliveries.first().copied())
        });
        Projected {
            module,
            candidate,
            deliveries,
            delivery,
            magic_context_locked,
        }
    }

    fn validate_flow_toggle(&self, item: &Item<'_>, checked: bool) -> Result<(), ErrorBody> {
        if !checked && item.locked() {
            return Err(refusal("item_locked"));
        }
        // Persona flow choices can be saved before their prerequisites arrive.
        // Catalog flow activation has its own confirmation from Automations.
        // For plain extras, a known run mode requires a usable package or template,
        // and unavailable required modules are already reflected in its state.
        if checked
            && item.other
            && !is_catalog(item.id)
            && !self.flows.get(item.id).is_some_and(|info| {
                info.runs.is_some() && matches!(info.state, State::Served | State::NeedsSetup)
            })
        {
            return Err(refusal("flow_unavailable"));
        }
        Ok(())
    }

    /// Whether the persona, the person's choice or an ability wants this flow.
    /// The page's `checked` also turns false when the package isn't installed.
    pub(super) fn wants_flow(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
        package: &str,
    ) -> bool {
        self.ability_flows.contains_key(package)
            || items(lists, self, stored)
                .iter()
                .find(|item| item.kind == Flow && item.id == package)
                .is_some_and(|item| item.choice(stored).checked)
    }

    pub(super) fn read(&self, lists: &PersonaLists, stored: &[AgentConfigurationItem]) -> Value {
        self.read_fields(lists, stored, true)
    }

    pub(super) fn read_without_skills(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
    ) -> Value {
        self.read_fields(lists, stored, false)
    }

    fn read_fields(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
        include_skills: bool,
    ) -> Value {
        let lists = &*self.page_lists(lists);
        let covered = self.covered_capabilities(lists, stored);
        let mut visible = self.visible_choices(stored, &covered);
        head_tools::project_choices(lists, &mut visible);
        let stored = visible.as_slice();
        let mut reply = json!({"capabilities": [], "flows": [], "skills": [], "other": {
            "capabilities": [], "flows": [], "skills": []
        }});
        let catalog_pins = include_skills.then(|| self.catalog.effective(lists, stored));
        for item in page_items(lists, self, stored, &covered) {
            if item.kind == Skill && !include_skills {
                continue;
            }
            if item.kind == Flow && self.hidden_catalog_flow_editions.contains(item.id) {
                continue;
            }
            let choice = &item.choice(stored);
            let projected = self.project(&item, choice);
            let checked = item.locked() || choice.checked || projected.magic_context_locked;
            let flow_ids = (item.kind == Flow)
                .then(|| self.persona_flow_ids.get(item.id))
                .flatten();
            let flow_state = |fallback| {
                // The template list can omit a flow whose existing copy still runs.
                if flow_ids.is_some_and(|ids| !ids.is_empty()) {
                    State::Served
                } else {
                    fallback
                }
            };
            let (field, mut row) = match item.kind {
                Capability => {
                    let applied = self.applied_capabilities.as_ref().filter(|_| {
                        !head_tools::native_group(lists, item.id)
                            && lists.embedded_capability_defaults.contains(item.id)
                    });
                    let names = applied.and_then(|tags| tags.get(item.id)?.get(projected.module?));
                    let checked = if applied.is_some() {
                        names.is_some_and(|tools| !tools.is_empty())
                    } else {
                        checked
                    };
                    let state =
                        if matches!(projected.delivery, Some(Pinned | Search)) && !self.codemode {
                            State::ProviderDown
                        } else {
                            projected
                                .candidate
                                .map_or(State::ProviderMissing, |candidate| candidate.state)
                        };
                    let candidates: Vec<_> = self
                        .capabilities
                        .get(item.id)
                        .into_iter()
                        .flat_map(|rows| {
                            rows.iter()
                                .filter(|(_, candidate)| candidate.state != State::ProviderMissing)
                                .map(|(module, _)| module)
                        })
                        .collect();
                    let tools: Vec<_> = projected
                        .candidate
                        .into_iter()
                        .flat_map(|candidate| &candidate.tools)
                        .map(|tool| {
                            let unticked = if applied.is_some() {
                                !names.is_some_and(|names| names.contains(&tool.name))
                            } else {
                                unticked(choice, &projected, &tool.name)
                            };
                            json!({"name": tool.name, "unticked": unticked})
                        })
                        .collect();
                    // Each candidate's tools, so the apps can list a new module's
                    // tools as soon as the person picks it under "Served by",
                    // before Save. Another module's tools start all ticked, since
                    // switching module clears the saved unticks. A candidate whose
                    // catalog gave no tool names is left out rather than listed
                    // as having none.
                    let candidate_tools: serde_json::Map<_, _> = self
                        .capabilities
                        .get(item.id)
                        .into_iter()
                        .flatten()
                        .filter(|(_, candidate)| {
                            candidate.state != State::ProviderMissing && !candidate.tools.is_empty()
                        })
                        .map(|(module, candidate)| {
                            let rows = if projected.module == Some(module.as_str()) {
                                tools.clone()
                            } else {
                                candidate
                                    .tools
                                    .iter()
                                    .map(|tool| json!({"name": tool.name, "unticked": false}))
                                    .collect()
                            };
                            (module.clone(), Value::Array(rows))
                        })
                        .collect();
                    let (title, summary) = capability_text(
                        item.id,
                        projected
                            .candidate
                            .and_then(|candidate| candidate.guide.as_ref())
                            .filter(|guide| guide.title.is_some())
                            .or_else(|| {
                                let module = projected.module.or_else(|| {
                                    let (namespace, _) = item.id.split_once(':')?;
                                    Some(prefrontal_core::identity::canonical_module(namespace))
                                })?;
                                self.capability_guides.get(module)?.get(item.id)
                            })
                            .or_else(|| projected.candidate?.guide.as_ref()),
                    );
                    let mut row = json!({"tag": item.id, "title": title,
                        "need": item.need, "locked": item.locked() || projected.magic_context_locked, "checked": checked,
                        "delivery": projected.delivery, "deliveries": projected.deliveries, "state": state,
                        "served_by": projected.module, "candidates": candidates, "tools": tools,
                        "candidate_tools": candidate_tools});
                    if let Some(summary) = summary {
                        row["summary"] = json!(summary);
                    }
                    if projected.magic_context_locked {
                        row["locked_reason"] = json!("magic_context_system_text");
                    }
                    ("capabilities", row)
                }
                Flow if is_catalog(item.id) => {
                    let status = self.catalog_flow_status.get(item.id);
                    let absent =
                        status.and_then(|status| status.state.as_deref()) == Some("not_installed");
                    let from_ability = self.ability_flows.get(item.id);
                    let text = self.installed_catalog_flows.get(item.id);
                    let title = text
                        .and_then(|text| text.title.as_deref().or(text.summary.as_deref()))
                        .unwrap_or(item.id);
                    let mut row = json!({"package": item.id,
                        "title": title,
                        "need": item.need, "locked": item.locked() || from_ability.is_some(),
                        "checked": (checked || from_ability.is_some()) && !absent,
                        "state": flow_state(self.catalog_flow_provider.unwrap_or(State::ProviderMissing)),
                        "runs": FlowRuns::Automatic,
                        "requires": {"modules": []}});
                    if let Some(summary) = text.and_then(|text| text.summary.as_deref()) {
                        row["summary"] = json!(summary);
                    }
                    if let Some(ability) = from_ability {
                        row["from_ability"] = json!(ability);
                    }
                    if let Some(status) = status {
                        if let Some(error) = &status.error {
                            row["ensure"] = json!({"state":"error", "error":error});
                            // The notice is about setting up a flow, not about stopping one.
                            if !status.stopping {
                                row["ensure"]["notice"] = json!("Setting up this automation for this Fonso failed. The error says why.");
                            }
                        } else if let Some(state) = &status.state {
                            let mut ensure = json!({"state":state});
                            if let Some(card) = &status.card_id {
                                ensure["card_id"] = json!(card);
                            }
                            if absent && status.ensure_absent {
                                ensure["notice"] = json!("This automation's package isn't installed on this computer, so it can't run here. Install it from the catalog to turn it on.");
                            }
                            row["ensure"] = ensure;
                        }
                    }
                    ("flows", row)
                }
                Flow => {
                    let info = self.flows.get(item.id);
                    let state = flow_state(info.map_or(State::ProviderMissing, |info| info.state));
                    let mut row = json!({"package": item.id,
                        "title": info.and_then(|info| info.title.as_deref()).unwrap_or(item.id),
                        "need": item.need, "locked": item.locked(), "checked": checked, "state": state,
                        "requires": {"modules": info.map_or(&[][..], |info| &info.modules)}});
                    if let Some(summary) = info.and_then(|info| info.summary.as_deref()) {
                        row["summary"] = json!(summary);
                    }
                    let runs = if flow_ids.is_some_and(|ids| !ids.is_empty())
                        || lists
                            .flows
                            .iter()
                            .any(|flow| flow.package == item.id && flow.instance.is_some())
                    {
                        Some(FlowRuns::Automatic)
                    } else {
                        info.and_then(|info| info.runs)
                    };
                    if let Some(runs) = runs {
                        row["runs"] = json!(runs);
                    }
                    ("flows", row)
                }
                Skill if is_catalog(item.id) => {
                    let Some(state) = catalog_pins
                        .as_ref()
                        .and_then(|pins| self.catalog.item(pins, lists, item.id))
                    else {
                        continue;
                    };
                    ("skills", self.catalog_row(&item, state))
                }
                Skill => (
                    "skills",
                    json!({"id": item.id, "title": self.skills.get(item.id).and_then(Option::as_deref).unwrap_or(item.id), "need": item.need,
                    "locked": item.locked(), "checked": checked, "delivery": projected.delivery,
                    "deliveries": projected.deliveries}),
                ),
                ConfigurationItemKind::Plugin => continue,
            };
            if item.kind == Flow {
                let disabled_override = self.disabled_persona_flows.contains(item.id);
                if disabled_override && item.locked() {
                    row["checked"] = json!(false);
                    row["locked"] = json!(false);
                }
                let checked = row["checked"].as_bool().unwrap_or(false);
                let can_toggle = !self.flow_edits_blocked
                    && !self.ability_flows.contains_key(item.id)
                    && !self.pending_flow_edits.contains(item.id)
                    && self.validate_flow_toggle(&item, !checked).is_ok();
                row["can_turn_on"] =
                    json!(!checked && (!item.locked() || disabled_override) && can_toggle);
                row["can_turn_off"] = json!(checked && can_toggle);
                if let Some(template_id) = mapped_id(item.id) {
                    row["template_id"] = json!(template_id);
                }
                if !item.other {
                    if let Some(ids) = flow_ids {
                        row["flow_ids"] = json!(ids);
                    }
                }
            }
            let target = if item.other {
                &mut reply["other"]
            } else {
                &mut reply
            };
            target[field]
                .as_array_mut()
                .expect("configuration list")
                .push(row);
        }
        reply
    }

    pub(super) fn validate(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
        changes: &[RequestedChange],
    ) -> Result<Vec<ConfigurationItemChange>, ErrorBody> {
        self.validate_with_flow_settings_policy(lists, stored, changes, REFUSE_FLOW_SETTINGS)
    }

    fn validate_with_flow_settings_policy(
        &self,
        lists: &PersonaLists,
        stored: &[AgentConfigurationItem],
        changes: &[RequestedChange],
        refuse_flow_settings: bool,
    ) -> Result<Vec<ConfigurationItemChange>, ErrorBody> {
        let lists = &*self.page_lists(lists);
        let covered = self.covered_capabilities(lists, stored);
        let mut visible = self.visible_choices(stored, &covered);
        head_tools::project_choices(lists, &mut visible);
        let saved = stored;
        let stored = visible.as_slice();
        let items = page_items(lists, self, stored, &covered);
        let catalog_pins = self.catalog.effective(lists, stored);
        let mut selections: Vec<_> = items.iter().map(|item| item.choice(stored)).collect();
        let mut changed = Vec::new();
        let mut seen = BTreeSet::new();
        let mut removed_aliases = BTreeSet::new();
        for change in changes {
            if change.delivery == Some(RequestedDelivery::Default) {
                return Err(refusal("invalid_params"));
            }
            let index = items
                .iter()
                .position(|item| item.kind == change.kind && item.id == change.id)
                .filter(|index| seen.insert(*index))
                .ok_or_else(|| refusal("invalid_params"))?;
            let item = &items[index];
            if item.kind == Skill && is_catalog(item.id) {
                changed.extend(self.catalog_change(lists, item, &catalog_pins, change)?);
                continue;
            }
            let requested_delivery = change
                .delivery
                .filter(|_| item.kind != Capability || !head_tools::native_group(lists, item.id));
            let delivery = match requested_delivery {
                Some(RequestedDelivery::Off | RequestedDelivery::Default) => {
                    return Err(refusal("delivery_not_allowed"));
                }
                Some(RequestedDelivery::Direct) => Some(Direct),
                Some(RequestedDelivery::Pinned) => Some(Pinned),
                Some(RequestedDelivery::Search) => Some(Search),
                None => None,
            };
            let before = &selections[index];
            let old = self.project(item, before);
            let mut after = before.clone();
            if let Some(checked) = change.checked.filter(|_| item.kind == Flow) {
                self.validate_flow_toggle(item, checked)?;
            }
            if (item.locked() || old.magic_context_locked)
                && ((item.kind != Flow && change.checked == Some(false))
                    || change
                        .unticked_tools
                        .as_ref()
                        .is_some_and(|tools| !tools.is_empty())
                    || delivery.is_some_and(|delivery| old.delivery != Some(delivery)))
            {
                return Err(refusal("item_locked"));
            }
            if let Some(module) = &change.served_by {
                if item.kind != Capability
                    || !self
                        .capabilities
                        .get(item.id)
                        .and_then(|rows| rows.get(module))
                        .is_some_and(|candidate| candidate.state != State::ProviderMissing)
                {
                    return Err(refusal("served_by_unknown"));
                }
                if old.module != Some(module) {
                    after.unticked_tools = None;
                }
                after.served_by = Some(module.clone());
            }
            if let Some(checked) = change.checked {
                after.checked = checked;
            }
            if let Some(settings) = &change.settings {
                if item.kind != Flow {
                    return Err(refusal("invalid_params"));
                }
                if refuse_flow_settings {
                    return Err(ErrorBody::new("invalid_params", FLOW_SETTINGS_REFUSED));
                }
                after.settings = Some(settings.clone());
            }
            if let Some(tools) = &change.unticked_tools {
                let selection = self.project(item, &after);
                if item.kind != Capability
                    || tools.iter().any(|name| {
                        !selection.candidate.is_some_and(|candidate| {
                            candidate.tools.iter().any(|tool| tool.name == *name)
                        })
                    })
                {
                    return Err(refusal("invalid_params"));
                }
                after.served_by = selection.module.map(str::to_owned);
                after.unticked_tools = Some(
                    tools
                        .iter()
                        .cloned()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect(),
                );
            }
            if let Some(delivery) = delivery {
                after.delivery = Some(delivery);
            }
            let new = self.project(item, &after);
            if new.magic_context_locked
                && (change.checked == Some(false)
                    || delivery.is_some_and(|delivery| delivery != Direct)
                    || change
                        .unticked_tools
                        .as_ref()
                        .is_some_and(|tools| !tools.is_empty()))
            {
                return Err(refusal("item_locked"));
            }
            if (delivery.is_some() || change.served_by.is_some() || change.checked == Some(true))
                && new
                    .delivery
                    .is_some_and(|delivery| !new.deliveries.contains(&delivery))
            {
                return Err(refusal("delivery_not_allowed"));
            }
            changed.push(ConfigurationItemChange::Set(after.clone()));
            if item.kind == Capability {
                for legacy in saved.iter().filter(|row| row.kind == Capability) {
                    if (covered.get(legacy.item_id.as_str()) == Some(&item.id)
                        || self
                            .alias_groups(&legacy.item_id)
                            .is_some_and(|groups| groups.contains(item.id)))
                        && removed_aliases.insert(legacy.item_id.as_str())
                    {
                        changed.push(ConfigurationItemChange::Remove {
                            kind: Capability,
                            item_id: legacy.item_id.clone(),
                        });
                    }
                }
            }
            selections[index] = after;
        }
        let mut tool_owners = BTreeMap::new();
        for (item, choice) in items.iter().zip(&selections) {
            let selected = self.project(item, choice);
            for (provider, name) in enabled_tools(choice, &selected) {
                if tool_owners
                    .insert(name, provider)
                    .is_some_and(|old| old != provider)
                {
                    return Err(refusal("tool_name_clash").with_detail(json!({"tool": name})));
                }
            }
        }
        let explicit_after = self
            .catalog
            .effective(lists, &with_changes(stored, &changed))
            .explicit;
        if explicit_after > catalog_skill::PIN_LIMIT && explicit_after > catalog_pins.explicit {
            return Err(
                refusal("catalog_pin_limit").with_detail(json!({"most": catalog_skill::PIN_LIMIT}))
            );
        }
        head_tools::expand_coarse(lists, saved, &mut changed);
        Ok(changed)
    }

    fn catalog_row(&self, item: &Item<'_>, state: CatalogItem) -> Value {
        let served = self.catalog.served.get(item.id);
        let title = served
            .and_then(|skill| skill.title.as_deref())
            .unwrap_or(item.id);
        let mut row =
            json!({"id": item.id, "title": title, "need": item.need, "locked": item.locked()});
        if let Some(skill) = served.filter(|skill| !skill.summary.is_empty()) {
            row["summary"] = json!(skill.summary);
        }
        match state {
            CatalogItem::Reachable {
                delivery,
                over_limit,
            } => {
                row["checked"] = json!(delivery != Delivery::Off);
                row["delivery"] = json!(delivery.as_str());
                row["deliveries"] = if item.locked() {
                    json!(["pinned"])
                } else {
                    json!(["pinned", "search", "off"])
                };
                if over_limit {
                    row["over_limit"] = json!(true);
                    row["notice"] = json!(OVER_LIMIT_NOTICE);
                }
            }
            CatalogItem::Missing { blocked } => {
                row["checked"] = json!(false);
                row["delivery"] = Value::Null;
                row["deliveries"] = json!([]);
                let (flag, notice) = if blocked {
                    ("blocked", BLOCKED_NOTICE)
                } else {
                    ("not_installed", NOT_INSTALLED_NOTICE)
                };
                row[flag] = json!(true);
                row["notice"] = json!(notice);
            }
        }
        row
    }

    /// Validates one change to a catalog skill item. `checked: false` or
    /// `delivery: "off"` turns it off; `checked: true` alone puts an `off` item
    /// back to its default and otherwise changes nothing; `pinned` or `search`
    /// sets that delivery.
    fn catalog_change(
        &self,
        lists: &PersonaLists,
        item: &Item<'_>,
        pins: &catalog_skill::CatalogPins,
        change: &RequestedChange,
    ) -> Result<Option<ConfigurationItemChange>, ErrorBody> {
        use RequestedDelivery as Requested;
        if change.served_by.is_some() {
            return Err(refusal("served_by_unknown"));
        }
        if change.unticked_tools.is_some() || change.settings.is_some() {
            return Err(refusal("invalid_params"));
        }
        let current = match self.catalog.item(pins, lists, item.id) {
            Some(CatalogItem::Reachable { delivery, .. }) => delivery,
            Some(CatalogItem::Missing { .. }) => return Err(refusal("item_not_installed")),
            None => return Err(refusal("invalid_params")),
        };
        let wanted = match (change.checked, change.delivery) {
            (_, Some(Requested::Direct | Requested::Default)) => {
                return Err(refusal("delivery_not_allowed"));
            }
            (Some(false), None | Some(Requested::Off)) | (None, Some(Requested::Off)) => {
                Some(Delivery::Off)
            }
            (Some(true) | None, Some(Requested::Pinned)) => Some(Delivery::Pinned),
            (Some(true) | None, Some(Requested::Search)) => Some(Delivery::Search),
            (Some(true) | None, None) => None,
            (Some(false), Some(Requested::Pinned | Requested::Search))
            | (Some(true), Some(Requested::Off)) => return Err(refusal("invalid_params")),
        };
        if item.locked() {
            return match wanted {
                None | Some(Delivery::Pinned) => Ok(None),
                Some(Delivery::Search | Delivery::Off) => Err(refusal("item_locked")),
            };
        }
        let set = |checked, delivery| {
            ConfigurationItemChange::Set(AgentConfigurationItem {
                kind: Skill,
                item_id: item.id.to_owned(),
                incarnation: self
                    .catalog
                    .served
                    .get(item.id)
                    .and_then(|skill| skill.incarnation.clone()),
                checked,
                delivery,
                served_by: None,
                unticked_tools: None,
                settings: None,
            })
        };
        Ok(match wanted {
            // Stored as `checked = 0` with no delivery.
            Some(Delivery::Off) => Some(set(false, None)),
            Some(Delivery::Pinned) => Some(set(true, Some(Pinned))),
            Some(Delivery::Search) => Some(set(true, Some(Search))),
            None if current == Delivery::Off => Some(ConfigurationItemChange::Remove {
                kind: Skill,
                item_id: item.id.to_owned(),
            }),
            None => None,
        })
    }
}

/// The stored rows as they would read after `changes` commit.
fn with_changes(
    stored: &[AgentConfigurationItem],
    changes: &[ConfigurationItemChange],
) -> Vec<AgentConfigurationItem> {
    let mut rows = stored.to_vec();
    for change in changes {
        match change {
            ConfigurationItemChange::Set(item) => {
                rows.retain(|row| row.kind != item.kind || row.item_id != item.item_id);
                rows.push(item.clone());
            }
            ConfigurationItemChange::Remove { kind, item_id } => {
                rows.retain(|row| row.kind != *kind || row.item_id != *item_id);
            }
        }
    }
    rows
}

fn unticked(choice: &AgentConfigurationItem, projected: &Projected<'_>, name: &str) -> bool {
    !projected.magic_context_locked
        && choice.served_by.as_deref() == projected.module
        && choice
            .unticked_tools
            .as_ref()
            .is_some_and(|tools| tools.iter().any(|tool| tool == name))
}

fn enabled_tools<'a>(
    choice: &AgentConfigurationItem,
    projected: &Projected<'a>,
) -> BTreeSet<(&'a str, &'a str)> {
    if !choice.checked && !projected.magic_context_locked {
        return BTreeSet::new();
    }
    projected
        .module
        .into_iter()
        .zip(std::iter::repeat(projected.candidate))
        .flat_map(|(module, candidate)| {
            candidate
                .into_iter()
                .flat_map(|candidate| &candidate.tools)
                .filter(|tool| !unticked(choice, projected, &tool.name))
                .map(move |tool| (module, tool.name.as_str()))
        })
        .collect()
}
