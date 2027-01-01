use prefrontal_base::persona::manifest::{
    CatalogFlowRef, CatalogManifest, PersonaCapability, PersonaNeed, PersonaOption, PersonaSkill,
};
use prefrontal_core_store::agent_configuration::{
    AgentConfiguration, AgentConfigurationError, ApplyAgentConfiguration, ConfigurationActor,
    ConfigurationChange, ConfigurationItemKind, ConfigurationOutcome, ConfigurationReplayOutcome,
    InitialAgentConfiguration,
};
use prefrontal_core_store::catalog_flow::{FlowSelection, TurnOn, TurnOnOutcome};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::manager_runtime::ManagerRuntime;

mod always_on;
mod catalog_flows;
mod catalog_hire;
pub use catalog_hire::ReviewedHireConfiguration;
mod edit_skills;
mod grandfathered_tools;
mod hire_titles;
mod inventory;
#[path = "agent_configuration/skills/knowhow_bridge.rs"]
mod knowhow_bridge;
mod model;
mod options;
mod persona;
mod persona_flows;
mod plan;
pub(crate) mod plugin_delivery;
mod role_package;
pub(crate) mod skills;
mod swe_head_rollout;
mod uses;
pub use knowhow_bridge::{knowhow_refusal, KnowhowInventory};
pub(crate) use persona::private_offer;
pub(crate) use plan::HeadPlanInput;
pub use plan::{compose_persona_direct_tools, DirectTools};
use plugin_delivery::PluginUpdate;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
#[cfg(test)]
mod tests;

pub const READ: &str = "agent.configuration";
pub const CONFIGURE: &str = "agent.configure";
pub const WATCH: &str = "agent.configuration_watch";
/// `item_locked` for an automation that runs because an ability is on. The
/// message of [`refusal`] names the persona as the reason, which is wrong here.
const ABILITY_ITEM_LOCKED: &str = "This automation runs because an ability is on for this Fonso, so it can't be switched here. To stop it, turn the ability off in this Fonso's settings.";
const LEGACY_INSTALL_REQUEST_PREFIX: &str = "catalog-install:";
pub(crate) use catalog_flows::{listed_catalog_flows, listed_private_flows};
pub use uses::catalog_use_candidate;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReadRequest {
    pub agent_id: String,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ReadTarget {
    Agent(ReadRequest),
    Persona {
        #[serde(rename = "personaId")]
        persona_id: String,
    },
    /// Everything a new persona may name here, on the persona it builds on.
    /// Only `true` is accepted.
    NewPersona {
        #[serde(rename = "newPersona", deserialize_with = "only_true")]
        _new_persona: (),
        #[serde(default)]
        extends: Option<String>,
    },
}

fn only_true<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    bool::deserialize(deserializer)?
        .then_some(())
        .ok_or_else(|| serde::de::Error::custom("newPersona must be true"))
}

pub struct ChangeRequest {
    pub agent_id: String,
    pub expected_revision: i64,
    pub request_key: String,
    skill_inventory_revision: Option<String>,
    changes: Vec<Change>,
    // Keep field presence and change order for replay, independently of validation.
    change_payload: Vec<Value>,
}

impl<'de> Deserialize<'de> for ChangeRequest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Wire {
            agent_id: String,
            expected_revision: i64,
            request_key: String,
            skill_inventory_revision: Option<String>,
            changes: Vec<Value>,
        }
        let wire = Wire::deserialize(deserializer)?;
        let changes = wire
            .changes
            .iter()
            .map(Change::deserialize)
            .collect::<Result<_, _>>()
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            agent_id: wire.agent_id,
            expected_revision: wire.expected_revision,
            request_key: wire.request_key,
            skill_inventory_revision: wire.skill_inventory_revision,
            changes,
            change_payload: wire.changes,
        })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Change {
    Local(RequestedChange),
    Option(options::Change),
    Autonomy(AutonomyChange),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AutonomyChange {
    #[serde(rename = "kind")]
    _kind: AutonomyKind,
    // A missing field is invalid; only an explicit null clears the preset.
    #[serde(deserialize_with = "autonomy_level")]
    level: Option<f64>,
}

fn autonomy_level<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<f64>, D::Error> {
    let level = Option::<f64>::deserialize(deserializer)?;
    if level.is_some_and(|level| !(0.0..=1.0).contains(&level)) {
        return Err(serde::de::Error::custom("invalid autonomy level"));
    }
    Ok(level)
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum AutonomyKind {
    Autonomy,
}

/// A delivery as `agent.configure` accepts it. `off` exists only on the wire:
/// a catalog skill turned off is stored as `checked = 0` with no delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestedDelivery {
    Direct,
    Pinned,
    Search,
    Off,
    Default,
}

/// One item change in an `agent.configure` request.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RequestedChange {
    pub kind: prefrontal_core_store::agent_configuration::ConfigurationItemKind,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<RequestedDelivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unticked_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<serde_json::Map<String, Value>>,
}

impl From<&ConfigurationChange> for RequestedChange {
    fn from(change: &ConfigurationChange) -> Self {
        use prefrontal_core_store::agent_configuration::ConfigurationDelivery;
        Self {
            kind: change.kind,
            id: change.id.clone(),
            checked: change.checked,
            delivery: change.delivery.map(|delivery| match delivery {
                ConfigurationDelivery::Direct => RequestedDelivery::Direct,
                ConfigurationDelivery::Pinned => RequestedDelivery::Pinned,
                ConfigurationDelivery::Search => RequestedDelivery::Search,
            }),
            served_by: change.served_by.clone(),
            unticked_tools: change.unticked_tools.clone(),
            settings: change.settings.clone(),
        }
    }
}

/// Display metadata for the configured persona. `version` is the installed
/// version, the built-in's revision or a local persona's digest, and `None`
/// while a configured catalog persona isn't served here yet.
#[derive(Serialize)]
struct PersonaId {
    id: String,
    version: Option<String>,
}

#[derive(Clone, Default)]
struct PersonaLists {
    capabilities: Vec<PersonaCapability>,
    protected_head_tools: bool,
    private_catalog_defaults: bool,
    /// The private persona builds on a Catalog persona, or was copied from one.
    private_catalog_base: bool,
    embedded_capability_defaults: std::collections::BTreeSet<String>,
    flows: Vec<CatalogFlowRef>,
    catalog_flows: Vec<prefrontal_core_store::catalog_flow::ListedFlow>,
    skills: Vec<PersonaSkill>,
    explicit_skills: std::collections::BTreeSet<String>,
    catalog_skill_defaults: std::collections::BTreeSet<String>,
    options: Vec<PersonaOption>,
}

impl From<&CatalogManifest> for PersonaLists {
    fn from(manifest: &CatalogManifest) -> Self {
        let lists = manifest.resolved_lists();
        Self {
            capabilities: lists.capabilities.to_vec(),
            protected_head_tools: false,
            private_catalog_defaults: false,
            private_catalog_base: false,
            embedded_capability_defaults: manifest.embedded_capability_defaults.clone(),
            flows: lists.flows.to_vec(),
            catalog_flows: Vec::new(),
            skills: lists.skills.to_vec(),
            explicit_skills: manifest
                .explicit_skill_settings()
                .iter()
                .map(|skill| skill.skill.clone())
                .collect(),
            catalog_skill_defaults: Default::default(),
            options: manifest.options.clone(),
        }
    }
}

pub fn refusal(code: &str) -> ErrorBody {
    let message = match code {
        "operator_carrier_required" => {
            "Only the person can read or change a Fonso's configuration, from the trusted desktop app or a paired phone."
        }
        "invalid_params" => "The request doesn't match this operation's parameters.",
        "invalid" => {
            "This persona has no such option, or the option has no such value. The configuration's options list each option and its values."
        }
        "agent_not_found" => "No Fonso has that id.",
        "persona_not_found" => "No installed persona has that id.",
        "unknown_persona" => "No installed persona has that name.",
        "agent_not_head" => "Only a Fonso has a configuration; workers use their role's tools.",
        "persona_unavailable" => "This Fonso's persona can't be loaded, so its lists can't be read.",
        "configuration_changed" => {
            "The configuration changed since it was read. Read it again (`detail.currentRevision`) and resend the changes."
        }
        "item_locked" => "That item is mandatory for this persona and can't be changed.",
        "delivery_not_allowed" => "That delivery isn't allowed for this item; `deliveries` lists the allowed ones.",
        "served_by_unknown" => "No module on this computer serves that capability under that name.",
        "tool_name_clash" => "Two chosen modules would serve a tool with the same name. Choose one of them.",
        "agent_moving" => "This Fonso is moving to another computer. Make the change after the move.",
        "agent_held_elsewhere" => "This Fonso runs on another computer, and that computer holds its configuration.",
        "skill_inventory_stale" => "The Skills list changed since it was read. Read it again and resend the change.",
        "skill_source_unavailable" => "That skill's source can't be checked right now, so nothing was changed. Try again.",
        "skill_legacy_file_id" => "This app can't tell which of the skills with this name you mean. Update the app, or change the skill there after the update.",
        "request_key_reused" => "This request key was already used for a different request. Use a new key.",
        "hire_in_progress" => "This Fonso's hire is still finishing. Try again once it has started.",
        "persona_not_ready" => "That persona isn't installed on this computer yet. Try again once its install finishes.",
        "item_not_installed" => "That skill isn't installed on this computer.",
        "flow_unavailable" => "That automation can't be turned on for this Fonso right now: its package or a module it needs isn't available on this computer. Nothing was changed.",
        "flow_change_must_be_alone" => {
            "Turning on an automation that isn't on this Fonso's list must be the only change in the request. Send it alone."
        }
        "flow_change_pending" => {
            "A change to this automation is still being set up. Read the configuration again once it finishes."
        }
        "flow_change_unconfirmed" => {
            "The change to the automation was saved, but setting it up hasn't finished yet. Send the same request again to see the result."
        }
        "flow_not_installed" => "That automation isn't installed on this computer. Install it from the catalog first.",
        "flow_change_refused" => {
            "Automations refused to turn this one on; `detail.code` says why."
        }
        "catalog_pin_limit" => "A Fonso can pin at most 200 catalog skills. Set some of them to search.",
        "plugin_delivery_unavailable" => "Service Connections couldn't be reached to check this Fonso's plugins. Try again.",
        "store_error" => "The configuration couldn't be read or saved. Try again.",
        _ => "The configuration request was refused.",
    };
    ErrorBody::new(code, message)
}

fn store_refusal(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "could not read or write agent configuration");
    refusal("store_error")
}

pub(crate) fn write_refusal(error: AgentConfigurationError) -> ErrorBody {
    match error {
        AgentConfigurationError::StaleRevision { current_revision } => stale(current_revision),
        AgentConfigurationError::Store(ref error) if error.refusal().is_none() => {
            store_refusal(error)
        }
        _ => refusal(error.configuration_code()),
    }
}

fn stale(current_revision: i64) -> ErrorBody {
    let mut error = refusal("configuration_changed");
    error.detail = Some(json!({"currentRevision": current_revision}));
    error
}

fn check_persona_ready(source: &persona::Source) -> Result<(), ErrorBody> {
    if *source == persona::Source::Unready {
        return Err(refusal("persona_not_ready"));
    }
    Ok(())
}

pub fn target(
    store: &AlfonsoCoreStore,
    id: &str,
) -> Result<prefrontal_core_store::agent_registry::AgentRow, ErrorBody> {
    use prefrontal_core_store::agent_registry::AgentRole;
    if id.trim().is_empty() {
        return Err(refusal("invalid_params"));
    }
    let agent = store
        .get_agent_row(id)
        .map_err(store_refusal)?
        .ok_or_else(|| refusal("agent_not_found"))?;
    if !matches!(
        agent.role,
        AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
    ) {
        return Err(refusal("agent_not_head"));
    }
    refuse_held_elsewhere(store, id)?;
    Ok(agent)
}

/// The computer a Fonso lives on holds its configuration. A row written on
/// another one changes nothing for the Fonso, and refuses its move there.
pub(crate) fn refuse_held_elsewhere(store: &AlfonsoCoreStore, id: &str) -> Result<(), ErrorBody> {
    if let Some(claim) = store
        .entorhinal_residence(id)
        .map_err(store_refusal)?
        .filter(|claim| claim.status == "held_elsewhere")
    {
        let mut detail = json!({"epoch": claim.epoch});
        if let Some(holder) = claim.holder.filter(|holder| !holder.is_empty()) {
            detail["holder"] = json!(holder);
        }
        let mut error = refusal("agent_held_elsewhere");
        error.detail = Some(detail);
        return Err(error);
    }
    Ok(())
}

/// Changes after any agent's plugins or local skills changed. An open
/// configuration watch then compares its own agent's [`skill_watch_counters`].
pub fn plugin_access_wake() -> tokio::sync::watch::Receiver<u64> {
    crate::plugin_access::watch_wake()
}

/// Plugin invalidations, local observations and legacy access changes, in that
/// order. A watch compares these counters only for the agent it serves.
pub fn skill_watch_counters(id: &str) -> (u64, u64, u64) {
    crate::plugin_access::watch_counters(id)
}

fn has_persona_choices(row: &AgentConfiguration, persona: &PersonaId) -> bool {
    !row.autonomy_only && has_persona_id(row, &persona.id)
}

fn has_persona_id(row: &AgentConfiguration, id: &str) -> bool {
    use prefrontal_base::persona::catalog::loader::{
        legacy_swe_head_package, local_parent_package,
    };

    legacy_swe_head_package(&row.persona_id)
        .unwrap_or_else(|| local_parent_package(&row.persona_id))
        == id
}

fn choices<'a>(
    persona: &PersonaId,
    stored: &'a Option<AgentConfiguration>,
) -> &'a [prefrontal_core_store::agent_configuration::AgentConfigurationItem] {
    stored
        .as_ref()
        .filter(|row| has_persona_choices(row, persona))
        .map_or(&[], |row| &row.items)
}

fn local_knowhow_inventory(
    store: &AlfonsoCoreStore,
    agent: &prefrontal_core_store::agent_registry::AgentRow,
    installed: &prefrontal_base::catalog_install::InstalledPackages,
    configured: &persona::Configured,
    stored: &Option<AgentConfiguration>,
) -> Result<prefrontal_base::skill_inventory::Inventory, ErrorBody> {
    let binding = store
        .runner_head_binding(&agent.agent_id)
        .map_err(store_refusal)?;
    let address = skills::address(agent);
    let root = skills::project_folder(binding.as_ref(), None, address.as_ref());
    Ok(skills::resolve_local(
        Some(agent),
        skills::local_sources(root, None),
        skills::packages(installed, &configured.lists),
        &configured.lists,
        choices(&configured.persona, stored),
    ))
}

fn knowhow_persona(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    installed: &prefrontal_base::catalog_install::InstalledPackages,
    stored: Option<&AgentConfiguration>,
) -> Result<
    Option<(
        prefrontal_core_store::agent_registry::AgentRow,
        persona::Configured,
    )>,
    ErrorBody,
> {
    let Some(agent) = store.get_agent_row(agent_id).map_err(store_refusal)? else {
        return Ok(None);
    };
    let configured = persona::configured(store, &agent, installed, stored)?;
    Ok(Some((agent, configured)))
}

impl ManagerRuntime {
    /// The published install projection this computer serves. Empty until the
    /// first install read is applied, and when no catalog consumer is attached.
    pub fn installed_packages(
        &self,
    ) -> std::sync::Arc<prefrontal_base::catalog_install::InstalledPackages> {
        let installed = self
            .persona
            .catalog_consumer()
            .map(|catalog| catalog.installed_packages());
        #[cfg(any(test, feature = "test-support"))]
        if installed.as_ref().is_none_or(|installed| {
            installed.pins().next().is_none()
                && installed.flows().is_none_or(|flows| flows.is_empty())
        }) {
            if let Some(installed) = test_support::installed_packages() {
                return installed;
            }
        }
        installed.unwrap_or_default()
    }

    pub async fn read_persona_configuration(&self, id: &str) -> Result<Value, ErrorBody> {
        if id.trim().is_empty() {
            return Err(refusal("invalid_params"));
        }
        use prefrontal_base::persona::catalog::loader::{
            legacy_swe_head_package, local_parent_package,
        };

        let id = legacy_swe_head_package(id).unwrap_or_else(|| local_parent_package(id));
        let installed = self.installed_packages();
        let mut private_title = None;
        let (persona, lists) = if model::is_catalog(id) {
            match persona::catalog(id, &installed)? {
                Some(configured) => (configured.persona, configured.lists),
                None => persona::came_along(id, &installed, &self.core_ctx.sqlite_path)?,
            }
        } else if let Some((persona, lists, title)) = persona::private(&self.store, id)? {
            private_title = Some(title);
            (persona, lists)
        } else {
            return Err(refusal("persona_not_found"));
        };
        let mut inventory = self
            .configuration_inventory(
                None,
                None,
                None,
                &lists,
                &installed,
                inventory::ToolInventory::Standard,
            )
            .await?;
        inventory.read_persona_flow_inventory(&self.store, None, &lists, !model::is_catalog(id))?;
        let mut reply = inventory.read(&lists, &[]);
        reply["options"] = options::read(&lists.options, None, None);
        reply["persona"] = json!(persona);
        if let Some(material) = installed.persona(id) {
            reply["persona"]["title"] = json!(material.display_title());
        }
        if let Some(title) = private_title {
            reply["persona"]["title"] = json!(title);
        }
        Ok(reply)
    }

    /// What a new persona may name on this computer: tools, installed catalog
    /// flows and skills, and home skill folders. The own lists hold what it
    /// inherits from `extends`, and `other` holds the rest.
    pub async fn read_new_persona_configuration(
        &self,
        extends: Option<&str>,
    ) -> Result<Value, ErrorBody> {
        let installed = self.installed_packages();
        let lists = persona::on_base(extends, &installed, &self.core_ctx.sqlite_path)?;
        let mut inventory = self
            .configuration_inventory(
                None,
                None,
                None,
                &lists,
                &installed,
                inventory::ToolInventory::Standard,
            )
            .await?;
        inventory.only_nameable_by_a_persona(&lists, &installed);
        let mut reply = inventory.read(&lists, &[]);
        inventory::add_pins(&mut reply, &installed);
        inventory::add_pins(&mut reply["other"], &installed);
        let cache =
            prefrontal_base::catalog_blob::BlobCache::for_database(&self.core_ctx.sqlite_path);
        let local = skills::local_sources(None, Some(&cache));
        let folders = local.home_folders();
        let resolved =
            skills::resolve_local(None, local, Vec::new(), &PersonaLists::default(), &[]);
        skills::view::offer_home_folders(&mut reply, &resolved, &folders);
        reply["options"] = options::read(&lists.options, None, None);
        Ok(reply)
    }

    pub async fn read_agent_configuration(&self, request: ReadRequest) -> Result<Value, ErrorBody> {
        let agent = target(&self.store, &request.agent_id)?;
        let binding = self
            .store
            .runner_head_binding(&request.agent_id)
            .map_err(store_refusal)?;
        let (stored, saved_options) = self
            .store
            .agent_configuration_with_options(&request.agent_id)
            .map_err(store_refusal)?;
        let installed = self.installed_packages();
        let mut configured = persona::configured(&self.store, &agent, &installed, stored.as_ref())?;
        let kept = persona::kept_lists(&self.store, &agent, &configured)?;
        let runs_on_kept = kept.is_some();
        if let Some(kept) = kept {
            configured.lists = kept;
        }
        let lists = &configured.lists;
        use inventory::ToolInventory;
        let saved_configuration = plan::has_saved_configuration(
            &configured,
            agent.persona_ref.as_deref(),
            stored.as_ref(),
            &saved_options,
        );
        let applied_defaults = stored
            .as_ref()
            .is_none_or(|row| !has_persona_choices(row, &configured.persona));
        let grandfathered =
            grandfathered_tools::inherits_defaults(agent.created_at_ms, stored.as_ref());
        let tool_inventory = if grandfathered {
            ToolInventory::Grandfathered { applied_defaults }
        } else if plan::restricts_default_tools(&configured, saved_configuration) {
            ToolInventory::Configured
        } else if applied_defaults {
            ToolInventory::AppliedDefaults
        } else {
            ToolInventory::Standard
        };
        let mut inventory = self
            .configuration_inventory(
                Some(&agent),
                binding.as_ref(),
                None,
                lists,
                &installed,
                tool_inventory,
            )
            .await?;
        let saved_choices = choices(&configured.persona, &stored);
        let mut choices = saved_choices.to_vec();
        let plan = binding
            .as_ref()
            .map(|binding| {
                prefrontal_base::fetch_plan::head_selection::applied_head_plan(&self.store, binding)
            })
            .transpose()
            .map_err(store_refusal)?;
        if let Some(plan) = &plan {
            inventory::project_applied_head_tools(
                &mut inventory,
                plan,
                &mut choices,
                tool_inventory,
            );
        }
        if grandfathered {
            choices.extend(grandfathered_tools::inherited_choices(&inventory, lists));
        }
        self.read_flow_switches(&mut inventory, &agent, &configured)?;
        let root = self.skill_project_folder(&agent, binding.as_ref()).await;
        let skills::ResolvedSkills {
            inventory: resolved,
            home_folders,
            plugins,
            ..
        } = self
            .resolved_skills(&agent, root.as_deref(), &installed, lists, saved_choices)
            .await;
        let applied_selection = plan.as_deref().and_then(|plan| {
            prefrontal_base::fetch_plan::head_selection::HeadSelection::from_plan(plan)
                .ok()
                .flatten()
        });
        let persona_applied = plan.is_some()
            && (runs_on_kept
                || skills::applied_persona_matches(
                    &self.store,
                    &agent.agent_id,
                    &configured,
                    &installed,
                )?);
        let mut reply = inventory.read_without_skills(lists, &choices);
        let home_folders =
            matches!(configured.source, persona::Source::Local).then_some(&home_folders);
        skills::view::legacy(&mut reply, &resolved, home_folders);
        reply["skillInventory"] = skills::view::inventory(
            &resolved,
            applied_selection.as_ref(),
            plan.is_some(),
            persona_applied,
        );
        use crate::runner_head_runtime::option_delivery;
        let applied = if let Some((binding, revision)) = binding.as_ref().and_then(|binding| {
            option_delivery::stamped_revision(&binding.plan).map(|revision| (binding, revision))
        }) {
            option_delivery::applied_values(&self.store, binding, revision)?
        } else {
            options::applied(&self.store, binding.as_ref())?
        };
        reply["options"] = options::read(&lists.options, Some(&saved_options), applied.as_ref());
        match plugins {
            Ok(plugins) => {
                // Service Connections names an added server with its own
                // title; older rows carry none, so the field stays absent
                // rather than empty. The page identifies the plugin by package.
                reply["plugins"] = json!(plugins
                    .into_iter()
                    .map(|plugin| {
                        let delivery = skills::view::guide_delivery(&resolved, &plugin.package)
                            .unwrap_or(prefrontal_base::skill_inventory::Delivery::Search);
                        let mut row = json!({"package": plugin.package,
                            "state": plugin.state.switch(), "delivery": delivery});
                        if let Some(title) = plugin.title {
                            row["title"] = json!(title);
                        }
                        row
                    })
                    .collect::<Vec<_>>());
            }
            Err(error) => {
                tracing::debug!(%error, "could not read Plexus plugin access");
                reply["plugins"] = json!([]);
                reply["pluginsUnavailable"] = json!(true);
            }
        }
        if matches!(configured.source, persona::Source::Catalog { .. }) {
            if let Ok((applied, before)) = persona::current(&self.store, &agent, &installed) {
                if applied.id == configured.persona.id
                    && applied.version != configured.persona.version
                {
                    reply["offer"] =
                        persona::offer(&before, lists, configured.persona.version.as_deref());
                }
            }
        }
        reply["persona"] = json!(configured.persona);
        if let Some(in_effect) = prefrontal_base::agent_persona::in_effect_if_different(
            &self.store,
            &agent,
            &installed,
            &configured.persona.id,
            configured.persona.version.as_deref(),
        )
        .map_err(|error| store_refusal(error.message))?
        {
            reply["persona_in_effect"] = in_effect;
        }
        reply["alwaysOn"] = always_on::read(lists, &saved_choices, &reply, plan.as_deref())?;
        reply["supportsAutonomyLevel"] = json!(true);
        if let Some(level) = stored.as_ref().and_then(|row| row.autonomy_level) {
            reply["autonomyLevel"] = json!(level);
        }
        reply["revision"] = json!(stored.map_or(0, |row| row.revision));
        Ok(reply)
    }

    fn check_configuration_hire(&self, agent: &str) -> Result<(), ErrorBody> {
        if self
            .store
            .agent_hire_in_progress(agent)
            .map_err(store_refusal)?
        {
            return Err(refusal("hire_in_progress"));
        }
        Ok(())
    }

    fn check_flow_change_pending(&self, agent: &str, package: &str) -> Result<(), ErrorBody> {
        if self
            .store
            .catalog_flow_change_pending(agent, package)
            .map_err(store_refusal)?
        {
            return Err(refusal("flow_change_pending"));
        }
        Ok(())
    }

    pub async fn configure_agent(
        &self,
        request: ChangeRequest,
    ) -> Result<ConfigurationOutcome, ErrorBody> {
        self.configure_agent_using(request, self).await
    }

    pub(crate) async fn configure_agent_using(
        &self,
        request: ChangeRequest,
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) -> Result<ConfigurationOutcome, ErrorBody> {
        if request.request_key.trim().is_empty()
            || request.request_key.starts_with("hire:")
            || request
                .request_key
                .starts_with(LEGACY_INSTALL_REQUEST_PREFIX)
            || request.expected_revision < 0
        {
            return Err(refusal("invalid_params"));
        }
        let agent = target(&self.store, &request.agent_id)?;
        let guard = prefrontal_base::runner_head_refresh::head_lock(&request.agent_id).await;
        self.check_configuration_hire(&request.agent_id)?;
        let skill_batch = edit_skills::Batch::new(&request);
        let fingerprint = skill_batch.fingerprint(&agent.agent_id)?;
        let replay = fingerprint.as_ref().map(|value| skill_batch.replay(value));
        if let Some(outcome) = self
            .store
            .agent_configuration_replay(&request.agent_id, &request.request_key, replay)
            .map_err(write_refusal)?
        {
            return match outcome {
                ConfigurationReplayOutcome::CatalogFlow(outcome) => {
                    catalog_flows::turn_on_result(outcome)
                }
                ConfigurationReplayOutcome::Configuration(outcome) => Ok(outcome),
            };
        }
        skill_batch.check_format()?;
        let changes = request
            .changes
            .iter()
            .filter_map(|change| match change {
                Change::Local(change) => Some(change),
                Change::Option(_) | Change::Autonomy(_) => None,
            })
            .collect::<Vec<_>>();
        let mut autonomy = None;
        for change in &request.changes {
            if let Change::Autonomy(change) = change {
                if autonomy.replace(change.level).is_some() {
                    return Err(refusal("invalid_params"));
                }
            }
        }
        for change in &changes {
            if change.kind == ConfigurationItemKind::Flow {
                self.check_flow_change_pending(&request.agent_id, &change.id)?;
            }
        }
        self.store
            .check_agent_configuration_movable(&request.agent_id)
            .map_err(write_refusal)?;
        let inputs = self
            .store
            .catalog_plan_inputs(&request.agent_id)
            .map_err(store_refusal)?;
        let stored = self
            .store
            .agent_configuration(&request.agent_id)
            .map_err(store_refusal)?;
        let revision = stored.as_ref().map_or(0, |row| row.revision);
        if revision != request.expected_revision
            || inputs.revision != stored.as_ref().map(|row| row.revision)
            || inputs.persona_ref != agent.persona_ref
        {
            return Err(stale(revision));
        }
        if self
            .awaits_guarded_swe_head_rollout(
                &inputs,
                stored
                    .as_ref()
                    .filter(|row| !row.autonomy_only)
                    .map(|row| row.persona_id.as_str()),
            )
            .map_err(store_refusal)?
        {
            return Err(refusal("persona_not_ready"));
        }
        let (_, projection) = self.store.catalog_projection_version();
        let installed = self.installed_packages();
        let configured = persona::configured(&self.store, &agent, &installed, stored.as_ref())?;
        check_persona_ready(&configured.source)?;
        let ability_flows = self
            .store
            .agent_ability_flows(&request.agent_id)
            .map_err(store_refusal)?;
        if changes.iter().any(|change| {
            change.kind == ConfigurationItemKind::Flow && ability_flows.contains_key(&change.id)
        }) {
            return Err(ErrorBody::new("item_locked", ABILITY_ITEM_LOCKED));
        }
        let lists = &configured.lists;
        let option_changes = options::validate(&lists.options, &request.changes)?;
        let binding = self
            .store
            .runner_head_binding(&request.agent_id)
            .map_err(store_refusal)?;
        if let Some(change) = changes.iter().find(|change| {
            catalog_flows::is_catalog_turn_on(change)
                && !lists
                    .catalog_flows
                    .iter()
                    .any(|flow| flow.package == change.id)
                && !stored.as_ref().is_some_and(|row| {
                    row.items.iter().any(|item| {
                        item.kind == ConfigurationItemKind::Flow
                            && item.item_id == change.id
                            && item.checked
                    })
                })
        }) {
            if request.changes.len() != 1 {
                return Err(refusal("flow_change_must_be_alone"));
            }
            catalog_flows::validate_turn_on(change)?;
            let outcome = self
                .store
                .begin_catalog_flow_turn_on(TurnOn {
                    selection: FlowSelection {
                        agent: &request.agent_id,
                        inputs: &inputs,
                        projection,
                        listed: Some(&lists.catalog_flows),
                        fallback_persona: &configured.persona.id,
                    },
                    package: &change.id,
                    request_key: &request.request_key,
                    expected_revision: request.expected_revision,
                })
                .map_err(write_refusal)?;
            // The flow reconciler sends the request to Basal from the persisted intent.
            // Release the head lock so other edits can commit while we await the outcome.
            drop(guard);
            return match outcome {
                TurnOnOutcome::Pending => {
                    self.wait_for_catalog_turn_on(&request.agent_id, &request.request_key)
                        .await
                }
                outcome => catalog_flows::turn_on_result(outcome),
            };
        }
        let local: Vec<_> = changes
            .into_iter()
            .filter(|change| !edit_skills::is_skill(change))
            .cloned()
            .collect();
        let mandatory_flows = model::mandatory_flows(lists);
        let clear_disabled_flows = local
            .iter()
            .filter(|change| {
                change.kind == ConfigurationItemKind::Flow
                    && change.checked == Some(true)
                    && mandatory_flows.contains(&change.id)
            })
            .map(|change| {
                prefrontal_core_store::flow_instance::instance_flow_id(
                    &change.id,
                    &request.agent_id,
                )
            })
            .collect::<Vec<_>>();
        let options_only = local.is_empty() && replay.is_none() && !option_changes.is_empty();
        let autonomy_only =
            local.is_empty() && replay.is_none() && option_changes.is_empty() && autonomy.is_some();
        let mut changes = if local.is_empty() {
            Vec::new()
        } else {
            let first_tool_edit = local
                .iter()
                .any(|change| change.kind == ConfigurationItemKind::Capability)
                && grandfathered_tools::inherits_defaults(agent.created_at_ms, stored.as_ref());
            let tool_inventory = if first_tool_edit {
                inventory::ToolInventory::Grandfathered {
                    applied_defaults: false,
                }
            } else if local.iter().any(|change| {
                change.kind == ConfigurationItemKind::Capability
                    && plan::runner_capability_group(&change.id).is_some()
            }) {
                inventory::ToolInventory::Configured
            } else {
                inventory::ToolInventory::Standard
            };
            let mut inventory = self
                .configuration_inventory(
                    Some(&agent),
                    binding.as_ref(),
                    None,
                    lists,
                    &installed,
                    tool_inventory,
                )
                .await?;
            let stored_choices = choices(&configured.persona, &stored);
            if first_tool_edit {
                let mut stored_choices = stored_choices.to_vec();
                if let Some(binding) = binding.as_ref() {
                    let plan = prefrontal_base::fetch_plan::head_selection::applied_head_plan(
                        &self.store,
                        binding,
                    )
                    .map_err(store_refusal)?;
                    inventory::project_applied_head_tools(
                        &mut inventory,
                        &plan,
                        &mut stored_choices,
                        tool_inventory,
                    );
                }
                grandfathered_tools::validate_first_edit(
                    &inventory,
                    lists,
                    &stored_choices,
                    &local,
                )?
            } else {
                inventory.validate(lists, stored_choices, &local)?
            }
        };
        let mut changed_plugin = false;
        let plugin_pins = if replay.is_some() {
            let root = self.skill_project_folder(&agent, binding.as_ref()).await;
            let items = choices(&configured.persona, &stored);
            let resolved = self
                .resolved_skills(&agent, root.as_deref(), &installed, lists, items)
                .await;
            let mut edits = skill_batch.validate(&resolved.inventory)?;
            edits.keep_package_incarnations(&installed);
            changed_plugin = edits.changes_plugins();
            let pins = match &resolved.unread_plugins {
                Some(unread) => {
                    let mut pins = self.desired_plugin_pins(
                        &agent.agent_id,
                        &resolved.inventory,
                        lists,
                        items,
                        unread,
                    )?;
                    edits.apply_plugin_pins(&mut pins);
                    PluginUpdate::Listed(pins)
                }
                None if plugin_delivery::can_pin(lists, stored.as_ref()) => PluginUpdate::Changed,
                None => PluginUpdate::Listed(Default::default()),
            };
            changes.extend(edits.writes);
            pins
        } else {
            PluginUpdate::List
        };
        let validated = Validated::new(&configured);
        let persona_incarnation = match &configured.source {
            // Keep the incarnation the selection was made against; reconcile
            // compares it with the installed one.
            persona::Source::Catalog { incarnation, .. } => stored
                .as_ref()
                .filter(|row| !row.autonomy_only && row.persona_id == configured.persona.id)
                .and_then(|row| row.persona_incarnation.clone())
                .or_else(|| incarnation.clone()),
            _ => None,
        };
        let recheck = || validated.recheck(&self.installed_packages(), &configured.persona.id);
        let change = ApplyAgentConfiguration {
            agent_id: &request.agent_id,
            persona_id: &configured.persona.id,
            persona_incarnation: persona_incarnation.as_deref(),
            expected_revision: request.expected_revision,
            updated_at_ms: crate::clock::now_ms(),
            updated_by: ConfigurationActor::Person,
            request_key: &request.request_key,
            changes: &changes,
        };
        let noop = replay.is_some()
            && changes.is_empty()
            && option_changes.is_empty()
            && clear_disabled_flows.is_empty()
            && autonomy.is_none();
        let outcome = if let Some(replay) = replay {
            if noop {
                if revision == 0 {
                    // A reset on an agent with no prior configuration leaves no row for a receipt.
                    return Ok(ConfigurationOutcome { revision });
                }
                self.store
                    .record_agent_configuration_noop(change, &recheck, projection, replay)
            } else {
                self.store
                    .apply_agent_configuration_with_flows_and_options_bound(
                        change,
                        &option_changes,
                        &recheck,
                        &lists.catalog_flows,
                        projection,
                        &clear_disabled_flows,
                        autonomy,
                        replay,
                    )
            }
        } else if let Some(level) = autonomy.filter(|_| autonomy_only) {
            self.store.apply_agent_autonomy(change, level, &recheck)
        } else {
            self.store.apply_agent_configuration_with_flows_and_options(
                change,
                &option_changes,
                &recheck,
                &lists.catalog_flows,
                projection,
                &clear_disabled_flows,
                autonomy,
            )
        }
        .map_err(|error| match error {
            AgentConfigurationError::Refused("configuration_changed") => {
                stale(request.expected_revision)
            }
            error => write_refusal(error),
        })?;
        if noop {
            return Ok(outcome);
        }
        if !clear_disabled_flows.is_empty() {
            if let Some(reconciler) = self.flows.flow_reconciler() {
                if let Err(error) =
                    prefrontal_base::flow_reconcile::override_changed(reconciler, &request.agent_id)
                {
                    tracing::warn!(agent_id = %request.agent_id, code = %error.code, "could not queue flow reconciliation after configuration");
                }
            }
        }
        if let Some(binding) = binding.filter(|_| !options_only && !autonomy_only) {
            if let Err(error) = self
                .mark_changed_catalog_plan_with_pins(&binding, plugin_pins)
                .await
            {
                tracing::debug!(
                    agent_id = request.agent_id,
                    code = error.code,
                    "could not compare catalog plan inputs after configuration"
                );
            }
            // The catalog comparison covers the persona, skills and plugins,
            // not the chosen tools. Without this request, the running chat
            // would get a new tool only at its next hourly plan check.
            if changed_plugin
                || changes
                    .iter()
                    .any(|change| change.kind() != ConfigurationItemKind::Flow)
            {
                self.request_runner_head_recompose(&request.agent_id);
            }
        }
        drop(guard);
        if !option_changes.is_empty() {
            if let Err(error) = self
                .refresh_saved_head_options(&request.agent_id, backend)
                .await
            {
                tracing::debug!(
                    agent_id = request.agent_id,
                    code = error.code,
                    "could not deliver committed head options"
                );
            }
        }
        Ok(outcome)
    }

    pub async fn initial_local_agent_configuration(
        &self,
        id: &str,
        version: &str,
        source: &prefrontal_base::persona::revision::SourceRevisionPayload,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[ConfigurationChange],
    ) -> Result<InitialAgentConfiguration, &'static str> {
        let lists = self
            .initial_local_persona_lists(version, source)
            .map_err(|_| "store_error")?;
        self.initial_configuration_for_lists(
            PersonaId {
                id: id.into(),
                version: Some(version.into()),
            },
            &lists,
            (!launch.bound_folder.is_empty()).then_some(launch.bound_folder.as_str()),
            changes,
            None,
        )
        .await
        .map(|(initial, _)| initial)
    }

    pub async fn initial_catalog_hire_configuration(
        &self,
        package: &str,
        version: &str,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[ConfigurationChange],
    ) -> Result<InitialAgentConfiguration, &'static str> {
        let installed = self.installed_packages();
        let configured = persona::catalog(package, &installed)
            .map_err(|_| "store_error")?
            .filter(|configured| configured.persona.version.as_deref() == Some(version))
            .ok_or("persona_not_ready")?;
        catalog_hire::validate_declared(&configured.lists, changes)?;
        self.initial_configuration_for_lists(
            configured.persona,
            &configured.lists,
            (!launch.bound_folder.is_empty()).then_some(launch.bound_folder.as_str()),
            changes,
            None,
        )
        .await
        .map(|(initial, _)| initial)
    }

    async fn initial_configuration_for_lists(
        &self,
        persona: PersonaId,
        lists: &PersonaLists,
        root: Option<&str>,
        changes: &[ConfigurationChange],
        review: Option<(
            &prefrontal_base::agent_hire::catalog::Review,
            &prefrontal_base::persona::revision::SourceRevisionPayload,
        )>,
    ) -> Result<(InitialAgentConfiguration, model::Inventory), &'static str> {
        let installed = self.installed_packages();
        let mut inventory = self
            .configuration_inventory(
                None,
                None,
                root,
                lists,
                &installed,
                inventory::ToolInventory::Standard,
            )
            .await
            .map_err(|_| "store_error")?;
        if let Some((review, source)) = review {
            catalog_hire::add_review_packages(&mut inventory, lists, review, source);
        }
        let changes: Vec<RequestedChange> = changes.iter().map(RequestedChange::from).collect();
        let changes = inventory.validate(lists, &[], &changes).map_err(|error| {
            match error.code.as_str() {
                "item_locked" => "item_locked",
                "delivery_not_allowed" => "delivery_not_allowed",
                "served_by_unknown" => "served_by_unknown",
                "tool_name_clash" => "tool_name_clash",
                "item_not_installed" => "item_not_installed",
                "catalog_pin_limit" => "catalog_pin_limit",
                _ => "invalid_params",
            }
        })?;
        let initial = InitialAgentConfiguration {
            persona_version: None,
            persona_id: persona.id,
            persona_incarnation: None,
            changes,
        };
        Ok((initial, inventory))
    }
}

/// Persona policy validated against the published catalog. Skill sources are
/// checked before the writer starts, not from inside its transaction.
struct Validated {
    material_key: Option<String>,
}

impl Validated {
    fn new(configured: &persona::Configured) -> Self {
        Self {
            material_key: match &configured.source {
                persona::Source::Catalog { material_key, .. } => Some(material_key.clone()),
                _ => None,
            },
        }
    }

    fn recheck(
        &self,
        installed: &prefrontal_base::catalog_install::InstalledPackages,
        persona_id: &str,
    ) -> Result<(), &'static str> {
        if let Some(key) = &self.material_key {
            if installed
                .persona(persona_id)
                .map(|material| material.material_key())
                != Some(key.as_str())
            {
                return Err("configuration_changed");
            }
        }
        Ok(())
    }
}
