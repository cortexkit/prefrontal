use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use cortexkit_role_tool_provider::{catalog, CATALOG_DIRECT, CATALOG_TOOLS};
use futures_util::stream::{FuturesUnordered, StreamExt};
use prefrontal_base::fetch_plan::{
    head_selection::{
        magic_context_required, skill_pin_text, CapabilityState, CatalogPreset, HeadSelection,
        SelectedCapability, PARAM,
    },
    head_tool_groups::{self, Selection as HeadToolGroups},
    plan::{PlanItem, PlanSpec, SessionKind, ToolItem, AFT_PROVIDER},
    preflight::{
        catalog_claims_tool_provider, manifest_from_answer, omit_unserved_tools,
        remove_tools_param, Discovery, Manifest, PreflightPort, Preflighter,
    },
    provider::{ProviderObservation, ProviderObservations},
    required::{hooks_meet, tools_meet, unoffered, Unserved},
    tool_definitions,
};
use prefrontal_base::{
    catalog_install::InstalledPackages,
    persona::{
        catalog::loader::head_persona_package,
        manifest::{CapabilityDelivery, SkillDelivery},
        private,
        revision::PreparedSourceRevision,
    },
    runner_head_refresh::AcceptedHead,
    skill_inventory::is_row_id_key,
};
use prefrontal_core_store::{
    agent_configuration::{
        AgentConfiguration, AgentConfigurationItem, ConfigurationActor, ConfigurationDelivery,
        ConfigurationItemKind, PersonaOptionValues,
    },
    catalog_plan::{Guard, Signature},
    CoreStoreError, PersonaRevisionWrite,
};
use serde_json::{json, Map, Value};
use std::sync::Arc;
use subc_protocol::ErrorBody;

use super::{
    choices,
    inventory::add_catalogue_with_legacy_rows,
    model::{Inventory, State},
    persona,
    plugin_delivery::PluginUpdate,
    refusal, store_refusal, ManagerRuntime, PersonaLists, PersonaNeed,
};

mod direct_tools;
mod private_choices;
mod retained;
mod skill_pins;
pub use direct_tools::{compose_persona_direct_tools, DirectTools};
pub(super) use private_choices::uses_ability;
use skill_pins::{shapes_tools, PlanSkillPins};

#[cfg(test)]
mod tests;

struct Provider {
    item: PlanItem,
    manifest: Manifest,
    tools_param: bool,
    direct_param: bool,
    /// The provider accepts `params.tools_missing: "omit"`, so a request that
    /// names a tool it no longer serves loses only that tool.
    omit_param: bool,
    /// The provider can't answer now, so `manifest` is what the head's last
    /// accepted plan records and nothing is fetched.
    retained: bool,
}

fn runner_served_provider(module: &str) -> bool {
    use prefrontal_base::runner_head_tools::{CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER};
    matches!(module, CEREBELLUM_HEAD_PROVIDER | PLEXUS_HEAD_PROVIDER)
}

fn runner_head(spec: &PlanSpec) -> bool {
    spec.tool_items.iter().any(|tool| {
        prefrontal_core::is_self(&tool.item.provider)
            && tool.item.preset.as_deref() == Some(prefrontal_base::runner_head_tools::PRESET)
    })
}

/// Whether a saved row says anything about the head's tools. A choice for one
/// skill or plugin guide on the Skills page doesn't.
fn chooses_tools(item: &AgentConfigurationItem) -> bool {
    match item.kind {
        ConfigurationItemKind::Plugin => false,
        ConfigurationItemKind::Skill => !is_row_id_key(&item.item_id),
        _ => true,
    }
}

fn person_saved_configuration(
    persona_id: &str,
    persona_ref: Option<&str>,
    row: Option<&AgentConfiguration>,
    options: &PersonaOptionValues,
) -> bool {
    // A system-written persona choice is not a save. Items and options
    // remain evidence of a save even if the system later updated the row.
    row.is_some_and(|row| {
        // Saving one skill also writes the row. It still records a persona the
        // person chose when that isn't the persona the head had without a row.
        let chose_persona = row.updated_by == ConfigurationActor::Person
            && (row.items.is_empty() || row.persona_id != head_persona_package(persona_ref));
        super::has_persona_id(row, persona_id)
            && (chose_persona || row.items.iter().any(chooses_tools) || !options.is_empty())
    })
}

pub(super) fn has_saved_configuration(
    configured: &persona::Configured,
    persona_ref: Option<&str>,
    saved: Option<&AgentConfiguration>,
    options: &PersonaOptionValues,
) -> bool {
    let saved = saved.filter(|row| !row.autonomy_only);
    let lists = &configured.lists;
    if lists.private_catalog_defaults {
        lists.private_catalog_base
            || private_choices::has_choice(
                lists,
                saved
                    .filter(|row| super::has_persona_choices(row, &configured.persona))
                    .map_or(&[], |row| row.items.as_slice()),
                options,
            )
    } else {
        person_saved_configuration(&configured.persona.id, persona_ref, saved, options)
    }
}

pub(super) fn restricts_default_tools(
    configured: &persona::Configured,
    has_saved_configuration: bool,
) -> bool {
    configured.lists.private_catalog_base
        || matches!(configured.source, persona::Source::Catalog { .. }) && has_saved_configuration
}

pub(super) fn runner_capability_group(tag: &str) -> Option<&'static str> {
    match tag {
        "browser.use/v1" | "cerebellum:browser.use/v1" => Some("browser.use/v1"),
        "computer.use/v1" | "cerebellum:computer.use/v1" => Some("computer.use/v1"),
        "web.search/v1" | "plexus:web.search/v1" => Some("web.search/v1"),
        "code.search.public/v1" | "plexus:code.search/v1" => Some("code.search.public/v1"),
        _ => None,
    }
}

fn deferred_runner_defaults<'a>(spec: &PlanSpec, lists: &'a PersonaLists) -> BTreeSet<&'a str> {
    if !runner_head(spec) {
        return BTreeSet::new();
    }
    let deferrable: BTreeSet<_> = spec
        .tool_items
        .iter()
        .filter(|item| runner_served_provider(&item.item.provider))
        .flat_map(|item| &item.tools)
        .filter(|tool| {
            spec.tool_definitions
                .get(&tool.name)
                .is_some_and(|definition| {
                    definition["modes"]
                        .as_array()
                        .is_some_and(|modes| modes.iter().any(|mode| mode == "codemode"))
                })
        })
        .flat_map(|tool| {
            tool.capabilities
                .iter()
                .filter_map(|tag| runner_capability_group(tag))
        })
        .collect();
    lists
        .capabilities
        .iter()
        .filter(|item| {
            item.default_delivery != CapabilityDelivery::Direct
                && runner_capability_group(&item.capability)
                    .is_some_and(|tag| deferrable.contains(tag))
        })
        .map(|item| item.capability.as_str())
        .collect()
}

fn runner_provider_choices(stored: &[AgentConfigurationItem]) -> Vec<AgentConfigurationItem> {
    let mut choices = Vec::new();
    for mut item in stored.iter().cloned() {
        if item.kind == ConfigurationItemKind::Capability {
            if let Some(tag) = runner_capability_group(&item.item_id) {
                if item.item_id != tag
                    && stored
                        .iter()
                        .any(|other| other.kind == item.kind && other.item_id == tag)
                {
                    continue;
                }
                item.item_id = tag.to_owned();
                if item
                    .served_by
                    .as_deref()
                    .is_some_and(prefrontal_core::is_self)
                {
                    // This saved choice pointed at a retired core relay.
                    // Use the runner plan's preferred provider for the group.
                    item.served_by = None;
                }
            }
        }
        choices.push(item);
    }
    choices
}

pub(crate) struct HeadPlanInput {
    configured: persona::Configured,
    grandfathered_tools: bool,
    protected_head_tools: bool,
    pub(super) saved: Option<AgentConfiguration>,
    installed: Arc<InstalledPackages>,
    resolved_skills: Option<prefrontal_base::skill_inventory::Inventory>,
    plan_pins: PlanSkillPins,
    /// The Fonso's plugin generation just before its plugin skills were
    /// listed. `None` when this plan didn't need the list.
    pub(crate) plugins_listed_at: Option<u64>,
    pub(crate) saved_options: PersonaOptionValues,
    pub(crate) guard: Guard,
}

impl HeadPlanInput {
    /// The capabilities the head's persona requires from modules. Prefrontal's
    /// own groups are served natively: [`HeadToolGroups`] adds a required one to
    /// the plan and refuses one that this version doesn't have.
    pub(crate) fn mandatory_capabilities(&self) -> impl Iterator<Item = &str> {
        self.configured
            .lists
            .capabilities
            .iter()
            .filter(|item| item.need == PersonaNeed::Mandatory)
            .map(|item| item.capability.as_str())
            .filter(|tag| !head_tool_groups::is_prefrontal_tag(tag))
    }

    pub(crate) fn head_tool_groups(&self, reply_option: bool) -> Result<HeadToolGroups, ErrorBody> {
        HeadToolGroups::from_choices(
            &self.configured.lists.capabilities,
            choices(&self.configured.persona, &self.saved),
            self.protected_head_tools,
            reply_option,
        )
    }

    pub(crate) fn ability_use_delivery(&self) -> Option<ConfigurationDelivery> {
        use prefrontal_base::runner_head_tools::{
            ABILITY_CAPABILITY, ABILITY_USE, CEREBELLUM_HEAD_PROVIDER,
        };

        let saved = choices(&self.configured.persona, &self.saved)
            .iter()
            .find(|item| {
                item.kind == ConfigurationItemKind::Capability && item.item_id == ABILITY_CAPABILITY
            });
        match saved {
            None => Some(ConfigurationDelivery::Search),
            Some(item)
                if item.checked
                    && item
                        .served_by
                        .as_deref()
                        .is_none_or(|id| id == CEREBELLUM_HEAD_PROVIDER)
                    && !item
                        .unticked_tools
                        .as_ref()
                        .is_some_and(|tools| tools.iter().any(|name| name == ABILITY_USE)) =>
            {
                Some(item.delivery.unwrap_or(ConfigurationDelivery::Search))
            }
            Some(_) => None,
        }
    }

    pub(crate) fn allows_runner_served_head_tool(&self, name: &str) -> bool {
        use prefrontal_base::runner_head_tools::{
            is_plexus_head_search_capability, PLEXUS_HEAD_PROVIDER,
        };
        // Check admission before fetching the provider, regardless of how the
        // admitted tool will be delivered.
        let tag = match name {
            "browser_use" => "browser.use/v1",
            "computer_use" => "computer.use/v1",
            _ => {
                let Some((_, tag)) = prefrontal_base::runner_head_tools::PLEXUS_HEAD_SEARCH
                    .iter()
                    .find(|(policy_name, _)| *policy_name == name)
                else {
                    return false;
                };
                tag
            }
        };
        let stored = choices(&self.configured.persona, &self.saved);
        let relevant_choices = || {
            stored.iter().filter(|item| {
                item.kind == ConfigurationItemKind::Capability
                    && runner_capability_group(&item.item_id) == Some(tag)
            })
        };
        // Untouched heads keep the runner's default grants. For configured heads,
        // the provider's catalog is not itself a grant.
        if !self.grandfathered_tools
            && restricts_default_tools(
                &self.configured,
                has_saved_configuration(
                    &self.configured,
                    self.guard.inputs.persona_ref.as_deref(),
                    self.saved.as_ref(),
                    &self.saved_options,
                ),
            )
            && !self
                .configured
                .lists
                .capabilities
                .iter()
                .any(|item| runner_capability_group(&item.capability) == Some(tag))
            && relevant_choices().next().is_none()
        {
            return false;
        }
        relevant_choices().all(|item| {
            item.checked
                && !item.unticked_tools.as_ref().is_some_and(|tools| {
                    // Plexus serves one tool per search capability. Keep
                    // a saved exclusion even if that tool has been renamed.
                    if item.served_by.as_deref() == Some(PLEXUS_HEAD_PROVIDER)
                        && is_plexus_head_search_capability(tag)
                    {
                        !tools.is_empty()
                    } else {
                        tools.iter().any(|tool| tool == name)
                    }
                })
        })
    }
}

fn revision_write(prepared: &PreparedSourceRevision) -> PersonaRevisionWrite {
    PersonaRevisionWrite {
        source_revision_hash: prepared.source_revision_hash.clone(),
        role: prepared.payload.role.clone(),
        payload_json: prepared.payload.canonical_json(),
        template_bundle_json: prepared.template_bundle_json(),
        created_at: crate::clock::now_ms(),
    }
}

impl ManagerRuntime {
    pub async fn follow_catalog_plan_changes(
        &self,
        catalog: &prefrontal_base::catalog_consumer::CatalogConsumer,
    ) {
        self.follow_catalog_plan_changes_with(
            catalog,
            self.flows.basal_client(),
            super::swe_head_rollout::SWE_HEAD_ROLLOUT_INTERVAL,
        )
        .await;
    }

    pub(super) async fn follow_catalog_plan_changes_with(
        &self,
        catalog: &prefrontal_base::catalog_consumer::CatalogConsumer,
        basal: &prefrontal_base::basal_core_client::BasalCoreClient,
        interval: std::time::Duration,
    ) {
        let mut changes = catalog.install_selection_changes();
        // The move's own writes (use reports, flow copies) cause install
        // reads, and each read wakes this loop. Run at most one move pass per
        // interval: a wake inside it waits for the interval to end, so a burst
        // of wakes costs one more pass, not one per wake.
        let mut attempts = super::swe_head_rollout::RolloutAttempts::default();
        let mut last_rollout: Option<tokio::time::Instant> = None;
        let mut rollout_owed = false;
        // A skill folder or a plugin's skills can change without an install
        // read. Then only the Fonso whose skills changed is compared.
        let mut skill_wake = crate::plugin_access::watch_wake();
        let mut compared = BTreeMap::new();
        let mut every_head = true;
        // A persona can need a flow whose arrival only the flow list shows.
        let mut flows = catalog.installed_flow_changes();
        let mut renewals = crate::persona_authoring::RenewalPass::default();
        let mut renewal_owed = true;
        let mut renewal_retry: Option<tokio::time::Instant> = None;
        loop {
            if self.store.catalog_has_applied_read() {
                rollout_owed |= every_head && super::swe_head_rollout::SWE_HEAD_ROLLOUT_ENABLED;
                // Before the plans are compared, so that an update of a base
                // reaches the Fonsos on a person's own persona as one plan change.
                if std::mem::take(&mut renewal_owed) {
                    let renewed = self.renew_private_personas(&mut renewals);
                    every_head |= renewed.saved;
                    renewal_retry = renewed.retry.then(|| {
                        tokio::time::Instant::now() + crate::persona_authoring::RENEWAL_RETRY
                    });
                }
                if rollout_owed && last_rollout.is_none_or(|at| at.elapsed() >= interval) {
                    rollout_owed = false;
                    self.rollout_swe_head_catalog_with(catalog, basal, &mut attempts)
                        .await;
                    last_rollout = Some(tokio::time::Instant::now());
                }
                match self.store.live_runner_head_binding_summaries() {
                    Ok(heads) => {
                        for head in heads {
                            // Read before comparing, so a change meanwhile isn't missed.
                            let (plugins, local, _) =
                                crate::plugin_access::watch_counters(&head.agent_id);
                            let before = compared.insert(head.agent_id.clone(), (plugins, local));
                            if !every_head && before.unwrap_or_default() == (plugins, local) {
                                continue;
                            }
                            // One plan at a time: comparing waits for providers,
                            // and all the plans together take a lot of memory.
                            let binding = match self.store.runner_head_binding(&head.agent_id) {
                                Ok(Some(binding)) => binding,
                                Ok(None) => continue,
                                Err(error) => {
                                    tracing::warn!(agent_id = head.agent_id, %error, "could not read a head to compare its plan");
                                    continue;
                                }
                            };
                            if let Err(error) = self.mark_changed_catalog_plan(&binding).await {
                                if !matches!(
                                    error.code.as_str(),
                                    "persona_not_ready" | "hire_in_progress"
                                ) {
                                    tracing::warn!(
                                        agent_id = binding.agent_id,
                                        code = error.code,
                                        "could not compare catalog plan inputs"
                                    );
                                }
                            }
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not list adopted heads to compare their plans")
                    }
                }
            }
            let due = last_rollout
                .filter(|_| rollout_owed)
                .map(|at| at + interval);
            tokio::select! {
                changed = changes.changed() => if changed.is_err() {
                    break;
                } else {
                    every_head = true;
                    renewal_owed = true;
                },
                Ok(()) = skill_wake.changed() => every_head = false,
                Ok(()) = flows.changed() => {
                    every_head = false;
                    renewal_owed = true;
                }
                () = tokio::time::sleep_until(renewal_retry.unwrap_or_else(tokio::time::Instant::now)), if renewal_retry.is_some() => {
                    every_head = false;
                    renewal_owed = true;
                }
                () = tokio::time::sleep_until(due.unwrap_or_else(tokio::time::Instant::now)), if due.is_some() => every_head = true,
            }
        }
    }

    pub(crate) async fn mark_changed_catalog_plan(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<(), ErrorBody> {
        self.mark_changed_catalog_plan_with_pins(binding, PluginUpdate::List)
            .await
    }

    pub(super) async fn mark_changed_catalog_plan_with_pins(
        &self,
        binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        plugins: PluginUpdate,
    ) -> Result<(), ErrorBody> {
        let agent = &binding.agent_id;
        let root = Path::new(&binding.project_root);
        let Some(mut input) = self.capture_head_plan_input(agent, root)? else {
            return Ok(());
        };
        let selection = HeadSelection::from_plan(&binding.plan)?.unwrap_or_default();
        let plugins = match plugins {
            PluginUpdate::Listed(pins) => Ok(Some(pins)),
            PluginUpdate::Changed => Ok(None),
            PluginUpdate::List => self
                .resolve_plugin_pins(
                    agent,
                    &input.configured,
                    &input.installed,
                    input.saved.as_ref(),
                    root,
                )
                .await
                .map(Some),
        };
        let active = input
            .guard
            .inputs
            .applied_revision
            .as_ref()
            .map(|hash| self.store.persona_revision(hash))
            .transpose()
            .map_err(store_refusal)?
            .flatten();
        let catalog = active
            .as_ref()
            .and_then(|revision| {
                serde_json::from_str::<prefrontal_base::persona::revision::SourceRevisionPayload>(
                    &revision.payload_json,
                )
                .ok()
            })
            .and_then(|payload| payload.catalog_pin);
        let legacy = Signature {
            persona: if input.guard.inputs.local_digest.is_some() {
                input.configured.persona.id.clone()
            } else if let Some(pin) = &catalog {
                pin.head.name.clone()
            } else if let Some(active) = &active {
                active.role.clone()
            } else {
                head_persona_package(input.guard.inputs.persona_ref.as_deref()).to_owned()
            },
            material_key: catalog
                .map(|pin| pin.material_key())
                .or_else(|| input.guard.inputs.local_digest.clone()),
            pins: selection
                .pinned_skills
                .into_iter()
                .filter(|(name, _)| super::model::is_catalog(name))
                .collect(),
            plugin_pins: selection.pinned_plugins,
        };
        let current = self
            .store
            .applied_catalog_plan(agent)
            .map_err(store_refusal)?;
        let current = current.as_ref().unwrap_or(&legacy);
        let known = plugins.as_ref().ok().and_then(Option::as_ref);
        if let Some(skills) = &input.resolved_skills {
            input.guard.signature = PlanSkillPins::read(&self.store, binding)?.comparable(
                input.guard.signature,
                current,
                skills,
                known,
            )?;
        }
        // Equal signatures clear the mark. Don't clear one that may be there
        // for a plugin skill this comparison knows nothing about.
        let complete = known.is_some_and(|pins| !pins.incomplete);
        if complete || input.guard.signature != *current {
            self.store
                .mark_catalog_plan_pending(agent, &input.guard, &legacy)
                .map_err(store_refusal)?;
        }
        plugins.map(|_| ())
    }

    pub(crate) fn capture_head_plan_input(
        &self,
        agent_id: &str,
        root: &Path,
    ) -> Result<Option<HeadPlanInput>, ErrorBody> {
        let inputs = self
            .store
            .catalog_plan_inputs(agent_id)
            .map_err(store_refusal)?;
        let projection = self.store.catalog_projection_version();
        self.check_head_hire_ready(agent_id)?;
        let (mut saved, saved_options) = self
            .store
            .agent_configuration_with_options(agent_id)
            .map_err(store_refusal)?;
        self.check_configured_head_ready_from(
            agent_id,
            saved.as_ref().filter(|row| !row.autonomy_only),
        )?;
        let Some(agent) = self.store.get_agent_row(agent_id).map_err(store_refusal)? else {
            return Ok(None);
        };
        if inputs.revision != saved.as_ref().map(|row| row.revision)
            || inputs.persona_ref != agent.persona_ref
        {
            return Err(refusal("configuration_changed"));
        }
        saved = saved.filter(|row| !row.autonomy_only);
        let installed = self.installed_packages();
        let configured = persona::configured(&self.store, &agent, &installed, saved.as_ref())?;
        let local_digest = (configured.source == persona::Source::Local)
            .then(|| configured.persona.version.as_ref())
            .flatten();
        if inputs.local_digest.as_ref() != local_digest {
            return Err(refusal("configuration_changed"));
        }
        let mut private_revision = None;
        let mut private_catalog_sensitive = false;
        let embedded_base = match &configured.source {
            persona::Source::Local => {
                let local = self
                    .store
                    .agent_local_persona(agent_id)
                    .map_err(store_refusal)?;
                let local = local
                    .as_ref()
                    .filter(|row| Some(&row.digest) == local_digest)
                    .ok_or_else(|| refusal("configuration_changed"))?;
                let package = local
                    .checked_package()
                    .ok_or_else(|| refusal("persona_unavailable"))?;
                if let Some(resolved) = private::resolved_dependencies(&package)? {
                    private_catalog_sensitive =
                        !resolved.packages.is_empty() || !resolved.github_skills.is_empty();
                }
                private_revision = Some(revision_write(&private::revision(&package)?));
                head_tool_groups::extends_builtin(package.body["extends"].as_str())
            }
            _ => false,
        };
        let active = inputs
            .applied_revision
            .as_ref()
            .map(|hash| self.store.persona_revision(hash))
            .transpose()
            .map_err(store_refusal)?
            .flatten();
        // A running stock head moves only after its replacement flows pass the
        // guarded rollout. An ordinary refresh must not bypass that check.
        if matches!(configured.source, persona::Source::Catalog { .. })
            && super::swe_head_rollout::may_need_guarded_rollout(
                saved.as_ref().map(|row| row.persona_id.as_str()),
            )
            && active.as_ref().is_some_and(|revision| {
                super::swe_head_rollout::is_stock_embedded_revision(&revision.payload_json)
            })
        {
            return Err(refusal("persona_not_ready"));
        }
        let active_revision =
            |record: prefrontal_core_store::PersonaRevisionRecord| PersonaRevisionWrite {
                source_revision_hash: record.source_revision_hash,
                role: record.role,
                payload_json: record.payload_json,
                template_bundle_json: record.template_bundle_json,
                created_at: record.created_at,
            };
        let revision = match &configured.source {
            persona::Source::Catalog { .. } => Some(revision_write(
                installed
                    .persona(&configured.persona.id)
                    .ok_or_else(|| refusal("persona_not_ready"))?
                    .revision(),
            )),
            persona::Source::Unready => return Err(refusal("persona_not_ready")),
            persona::Source::Local => private_revision.or_else(|| active.map(active_revision)),
        };
        let protected_head_tools = embedded_base
            || configured.lists.protected_head_tools
            || revision.as_ref().is_some_and(|revision| {
                serde_json::from_str::<prefrontal_base::persona::revision::SourceRevisionPayload>(
                    &revision.payload_json,
                )
                .ok()
                .and_then(|payload| payload.catalog_pin)
                .is_some_and(|pin| head_tool_groups::protected_catalog_pin(&pin))
            });
        let stored = choices(&configured.persona, &saved);
        let cache =
            prefrontal_base::catalog_blob::BlobCache::for_database(&self.core_ctx.sqlite_path);
        let resolved = super::skills::resolve_local(
            Some(&agent),
            super::skills::local_sources(Some(root), Some(&cache)),
            super::skills::packages(&installed, &configured.lists),
            &configured.lists,
            stored,
        );
        // Before the first install read, a saved row ID that nothing answers to
        // may be a package. Composing now would drop its pin until the read.
        if !self.store.catalog_has_applied_read()
            && stored.iter().any(|item| {
                item.kind == ConfigurationItemKind::Skill
                    && item.delivery == Some(ConfigurationDelivery::Pinned)
                    && is_row_id_key(&item.item_id)
                    && resolved.row(&item.item_id).is_none()
            })
        {
            return Err(refusal("persona_not_ready"));
        }
        let plan_pins = self
            .store
            .runner_head_binding(agent_id)
            .map_err(store_refusal)?
            .map(|binding| PlanSkillPins::read(&self.store, &binding))
            .transpose()?
            .unwrap_or_default();
        let pins = super::model::CatalogSkills::effective_rows(&resolved)
            .surviving
            .into_iter()
            .map(|name| {
                let text = skill_pin_text(
                    installed.skill_title(&name).unwrap_or(&name),
                    installed.skill_description(&name).unwrap_or_default(),
                );
                (name, text)
            })
            .collect();
        let material_key = match &configured.source {
            persona::Source::Catalog { material_key, .. } => Some(material_key.clone()),
            persona::Source::Local => inputs.local_digest.clone(),
            _ => None,
        };
        let signature = Signature {
            persona: configured.persona.id.clone(),
            material_key,
            pins,
            plugin_pins: BTreeMap::new(),
        };
        // Exact dependencies can include only ancestry or inherited flows,
        // neither of which appears in the saved rows or the skill selection.
        let catalog_sensitive = private_catalog_sensitive
            || matches!(configured.source, persona::Source::Catalog { .. })
            || configured
                .lists
                .skills
                .iter()
                .any(|skill| super::model::is_catalog(&skill.skill))
            || resolved.catalog_pins().next().is_some()
            || stored.iter().any(|item| {
                matches!(
                    item.kind,
                    prefrontal_core_store::agent_configuration::ConfigurationItemKind::Skill
                        | prefrontal_core_store::agent_configuration::ConfigurationItemKind::Flow
                ) && super::model::is_catalog(&item.item_id)
            });
        let grandfathered_tools =
            super::grandfathered_tools::inherits_defaults(agent.created_at_ms, saved.as_ref());
        private_choices::filter_saved_rows(&configured.lists, &mut saved);
        let guard = Guard {
            inputs,
            projection: catalog_sensitive.then_some(projection),
            persona: revision,
            signature,
        };
        Ok(Some(HeadPlanInput {
            configured,
            grandfathered_tools,
            protected_head_tools,
            saved,
            installed,
            resolved_skills: Some(resolved),
            plan_pins,
            plugins_listed_at: None,
            saved_options,
            guard,
        }))
    }

    pub(crate) fn check_configured_head_ready(&self, agent_id: &str) -> Result<(), ErrorBody> {
        self.check_head_hire_ready(agent_id)?;
        let row = self
            .store
            .agent_configuration(agent_id)
            .map_err(store_refusal)?;
        self.check_configured_head_ready_from(
            agent_id,
            row.as_ref().filter(|row| !row.autonomy_only),
        )
    }

    fn check_head_hire_ready(&self, agent_id: &str) -> Result<(), ErrorBody> {
        if self
            .store
            .catalog_hire_persona(agent_id)
            .map_err(store_refusal)?
            .is_some()
        {
            return Err(refusal("hire_in_progress"));
        }
        Ok(())
    }

    fn check_configured_head_ready_from(
        &self,
        agent_id: &str,
        row: Option<&AgentConfiguration>,
    ) -> Result<(), ErrorBody> {
        let Some(row) = row else {
            if self
                .restored_packages_waiting(agent_id, None)
                .map_err(store_refusal)?
            {
                return Err(refusal("persona_not_ready"));
            }
            return Ok(());
        };
        let catalog_persona = super::model::is_catalog(&row.persona_id)
            && !self
                .store
                .agent_has_local_persona(agent_id)
                .map_err(store_refusal)?;
        if (catalog_persona
            || row.items.iter().any(|item| {
                item.kind
                    == prefrontal_core_store::agent_configuration::ConfigurationItemKind::Skill
                    && super::model::is_catalog(&item.item_id)
            }))
            && !self.store.catalog_has_applied_read()
        {
            return Err(refusal("persona_not_ready"));
        }
        if catalog_persona {
            let installed = self.installed_packages();
            if installed.persona(&row.persona_id).is_none() {
                return Err(refusal("persona_not_ready"));
            }
        }
        if self
            .restored_packages_waiting(agent_id, Some(row))
            .map_err(store_refusal)?
        {
            return Err(refusal("persona_not_ready"));
        }
        Ok(())
    }

    pub(crate) fn restored_packages_waiting(
        &self,
        agent: &str,
        row: Option<&AgentConfiguration>,
    ) -> Result<bool, CoreStoreError> {
        if self.store.restored_marker()?.is_none() {
            return Ok(false);
        }
        let Some(locked) = self.store.catalog_use_lock() else {
            return Ok(false);
        };
        let installed = self.installed_packages();
        // An older version that is here serves until its update arrives, as on any computer.
        let waiting = |package: &str| {
            locked.contains_key(package) && !installed.pins().any(|pin| pin.name == package)
        };
        if let Some(row) = row {
            if waiting(&row.persona_id)
                || row.items.iter().any(|item| {
                    matches!(
                        item.kind,
                        ConfigurationItemKind::Skill | ConfigurationItemKind::Flow
                    ) && waiting(&item.item_id)
                })
            {
                return Ok(true);
            }
        } else if let Some(agent) = self
            .store
            .get_agent_row(agent)
            .map_err(|error| CoreStoreError::new(error.to_string()))?
        {
            if waiting(
                prefrontal_base::persona::catalog::loader::head_persona_package(
                    agent.persona_ref.as_deref(),
                ),
            ) {
                return Ok(true);
            }
        }
        Ok(self
            .store
            .agent_ability_flows(agent)?
            .keys()
            .any(|package| waiting(package)))
    }

    pub(crate) async fn configure_head_plan_from<P: PreflightPort>(
        &self,
        input: &HeadPlanInput,
        spec: &mut PlanSpec,
        preflighter: &Preflighter<P>,
        modules: &[Value],
        root: &Path,
    ) -> Result<(), ErrorBody> {
        // A running chat goes on without a module whose yes is gone, so that
        // the module is out of it. Its Fonso then takes no new turn. A new chat
        // is refused instead.
        if preflighter.accepted_head.is_some() {
            spec.module_hooks.missing = input
                .mandatory_capabilities()
                .find_map(|tag| not_allowed(spec, modules, tag));
        }
        self.configure_head_tools_from(input, spec, preflighter, modules, root)
            .await?;
        // A chosen provider can still be left out, for example when it can't
        // serve only the tools the head may have.
        if let Some(tag) = input
            .mandatory_capabilities()
            .find(|tag| !meets(spec, modules, tag) && !held_for(spec, modules, tag))
        {
            return Err(Unserved::new(tag).refusal());
        }
        if let Some(skills) = &input.resolved_skills {
            let pins = input.plan_pins.local(skills, &input.guard.signature.pins)?;
            if !pins.is_empty() {
                add_pins(spec, |selection| selection.pinned_skills = pins)?;
            }
        }
        Ok(())
    }

    async fn configure_head_tools_from<P: PreflightPort>(
        &self,
        input: &HeadPlanInput,
        spec: &mut PlanSpec,
        preflighter: &Preflighter<P>,
        modules: &[Value],
        root: &Path,
    ) -> Result<(), ErrorBody> {
        retained::restore_items(spec, preflighter);
        let persona::Configured { persona, lists, .. } = &input.configured;
        let saved = &input.saved;
        let stored = choices(persona, saved);
        // Native groups have already shaped the core catalog. Only choices on
        // embedded bases and persona-base before 1.4.1 still use this path.
        let legacy_tag = |tag: &str| {
            !head_tool_groups::is_prefrontal_tag(tag)
                || (input.protected_head_tools
                    && (head_tool_groups::has_legacy_selection(tag)
                        || head_tool_groups::is_coarse_tag(tag))
                    && lists.capabilities.iter().any(|row| row.capability == tag))
        };
        let mut provider_lists = lists.clone();
        provider_lists
            .capabilities
            .retain(|row| legacy_tag(&row.capability));
        let lists = &provider_lists;
        let stored: Vec<_> = stored
            .iter()
            .filter(|row| row.kind != ConfigurationItemKind::Capability || legacy_tag(&row.item_id))
            .cloned()
            .collect();
        let stored = stored.as_slice();
        let runner_choices = runner_head(spec).then(|| runner_provider_choices(stored));
        let stored = runner_choices.as_deref().unwrap_or(stored);
        let persona_ref = input.guard.inputs.persona_ref.as_deref();
        let has_saved_configuration = has_saved_configuration(
            &input.configured,
            persona_ref,
            saved.as_ref(),
            &input.saved_options,
        );
        let strict_tools = !input.grandfathered_tools
            && restricts_default_tools(&input.configured, has_saved_configuration);
        let catalog_defaults = !has_saved_configuration
            && (input.configured.lists.private_catalog_defaults
                || matches!(input.configured.source, persona::Source::Catalog { .. }));
        let has_persona_defaults =
            catalog_defaults || !lists.embedded_capability_defaults.is_empty();
        let persona_default =
            |tag: &str| catalog_defaults || lists.embedded_capability_defaults.contains(tag);
        // Searchable skills don't add prompt pins or change tool admission.
        let has_skill_pins = input.resolved_skills.as_ref().map_or_else(
            || {
                lists.skills.iter().any(|skill| {
                    lists.explicit_skills.contains(&skill.skill)
                        && (skill.need == PersonaNeed::Mandatory
                            || skill.default_delivery == SkillDelivery::Pinned)
                })
            },
            |resolved| {
                resolved
                    .rows()
                    .any(|row| row.pin_in_prompt() && shapes_tools(row))
            },
        );
        let runner_defaults = deferred_runner_defaults(spec, lists);
        // A catalog migration isn't a person saving a new tool list. Search
        // defaults can still be added without adding a direct tool or a pin.
        let searchable = |item: &super::PersonaCapability| {
            !has_saved_configuration
                && matches!(input.configured.source, persona::Source::Catalog { .. })
                && runner_head(spec)
                && item.need == PersonaNeed::Recommended
                && item.default_delivery == CapabilityDelivery::Search
                && runner_capability_group(&item.capability).is_none()
        };
        let search_defaults: BTreeSet<_> = lists
            .capabilities
            .iter()
            .filter(|item| searchable(item))
            .map(|item| item.capability.as_str())
            .collect();
        // A mandatory capability isn't a default a plan can go without. When the
        // plan meets it already, nothing changes; otherwise it is looked for as
        // on a configured head, and refused if no module meets it.
        let unmet_defaults: BTreeSet<_> = input
            .mandatory_capabilities()
            .filter(|tag| {
                !has_saved_configuration && persona_default(tag) && !meets(spec, modules, tag)
            })
            .collect();
        let added_defaults: BTreeSet<_> = search_defaults.union(&unmet_defaults).copied().collect();
        let only_runner_defaults = (!runner_defaults.is_empty() || !added_defaults.is_empty())
            && !has_saved_configuration
            && !has_skill_pins
            && lists
                .capabilities
                .iter()
                .all(|item| persona_default(&item.capability));
        // Preserve the existing direct grants on untouched heads.
        let legacy_lists = (!has_saved_configuration && has_persona_defaults).then(|| {
            let mut legacy = lists.clone();
            legacy.capabilities.retain(|item| {
                !persona_default(&item.capability)
                    || runner_defaults.contains(item.capability.as_str())
                    || added_defaults.contains(item.capability.as_str())
            });
            legacy
        });
        let lists = legacy_lists.as_ref().unwrap_or(lists);
        // The automations (flows) a persona already declares don't select tools or add
        // skill pointers, so a persona with only those keeps today's plan unchanged.
        if lists.capabilities.is_empty() && !has_skill_pins && !has_saved_configuration {
            return Ok(());
        }
        let defaults = only_runner_defaults.then_some(&added_defaults);
        let (mut providers, inconclusive) =
            observed_provider_catalogs(spec, preflighter, modules, root, defaults).await;
        let unanswered = inconclusive.keys().cloned().collect();
        retained::restore_catalogs(spec, preflighter, inconclusive, defaults, &mut providers);
        if has_saved_configuration && !lists.embedded_capability_defaults.is_empty() {
            preserve_runner_exclusions(spec, &mut providers);
        }
        let mut inventory = Inventory {
            skills: prefrontal_base::knowhow::installed_titles(Some(root))
                .map(|(id, title)| (id, Some(title)))
                .collect(),
            catalog: super::model::CatalogSkills::from_installed(&input.installed, lists),
            without_tools: input
                .mandatory_capabilities()
                .map(|tag| {
                    let met = if held_for(spec, modules, tag) {
                        Ok(())
                    } else {
                        hooks_meet(spec, modules, tag)
                            .unwrap_or_else(|| Err(unoffered(modules, tag, &unanswered)))
                    };
                    (tag.to_owned(), met)
                })
                .collect(),
            ..Inventory::default()
        };
        // Older configurations could save choices for provider aliases or traits
        // as well as activities. Keep the saved rows and mandatory local declarations
        // usable in plans even when the page doesn't list tools for their tags.
        let legacy_rows = stored
            .iter()
            .filter(|item| item.kind == ConfigurationItemKind::Capability)
            .map(|item| item.item_id.as_str())
            .chain(lists.capabilities.iter().filter_map(|item| {
                (item.need == PersonaNeed::Mandatory).then_some(item.capability.as_str())
            }))
            .collect();
        for (module, provider) in &providers {
            add_catalogue_with_legacy_rows(
                &mut inventory,
                module,
                &provider.manifest,
                State::Served,
                provider.direct_param,
                &legacy_rows,
            );
        }
        for (tag, candidates) in &inventory.capabilities {
            if let Some(module) = spec
                .tool_items
                .iter()
                .map(|item| &item.item.provider)
                .find(|module| candidates.contains_key(*module))
            {
                inventory.preferred.insert(tag.clone(), module.clone());
            } else if candidates.contains_key(AFT_PROVIDER) {
                inventory
                    .preferred
                    .insert(tag.clone(), AFT_PROVIDER.to_owned());
            }
        }
        let available_lists = ((has_saved_configuration
            || !runner_defaults.is_empty()
            || !added_defaults.is_empty())
            && has_persona_defaults)
            .then(|| {
                let mut available = lists.clone();
                // A shipped default that isn't mandatory cannot require installing
                // a provider. The desktop still shows the declaration as
                // unavailable there.
                available.capabilities.retain(|item| {
                    item.need == PersonaNeed::Mandatory
                        || !persona_default(&item.capability)
                        || inventory
                            .capabilities
                            .get(&item.capability)
                            .is_some_and(|candidates| {
                                candidates
                                    .values()
                                    .any(|candidate| !candidate.tools.is_empty())
                            })
                });
                available
            });
        let lists = available_lists.as_ref().unwrap_or(lists);
        let mut selection =
            inventory.head_selection_using_skills(lists, stored, input.resolved_skills.as_ref())?;
        retained::restore_empty_capabilities(preflighter, &providers, &mut selection);
        if let Some(resolved) = &input.resolved_skills {
            selection
                .pinned_skills
                .retain(|key, _| resolved.alias_owner(key).is_some_and(shapes_tools));
        }
        selection.runner_providers_only = only_runner_defaults;
        // An older provider that cannot defer a tool normally falls back to
        // Direct. Never make that substitution for an automatic search grant.
        selection.capabilities.retain(|tag, selected| {
            !search_defaults.contains(tag.as_str())
                || selected.delivery == ConfigurationDelivery::Search
        });
        selection
            .capabilities
            .retain(|tag, selected| !selected.tools.is_empty() || !persona_default(tag));
        for (name, pin) in &input.guard.signature.pins {
            if let Some(text) = selection.pinned_skills.get_mut(name) {
                *text = pin.clone();
            }
        }
        let configured = configured_capabilities(lists, stored);
        if !strict_tools && configured.is_empty() && selection.pinned_skills.is_empty() {
            if let Some(item) = spec
                .system_text_items
                .iter_mut()
                .find(|item| prefrontal_core::is_self(&item.provider))
            {
                item.params.insert(PARAM.to_owned(), json!(selection));
            }
            return Ok(());
        }
        retained::withhold_unfiltered(
            spec,
            preflighter,
            &configured,
            &mut providers,
            &mut selection,
        );
        apply_selection(
            spec,
            preflighter,
            root,
            providers,
            &configured,
            &mut selection,
            strict_tools,
        )
        .await
    }

    /// Add the plugin skills the prompt should name, from one listing.
    pub(crate) async fn configure_plugin_pins(
        &self,
        agent: &str,
        input: &mut HeadPlanInput,
        spec: &mut PlanSpec,
        _scope: &prefrontal_base::flow_relay::HeadScope,
        root: &Path,
    ) -> Result<(), ErrorBody> {
        if !super::plugin_delivery::can_pin(&input.configured.lists, input.saved.as_ref()) {
            return Ok(());
        }
        input.plugins_listed_at = Some(crate::plugin_access::generation(agent));
        let pins = self
            .resolve_plugin_pins(
                agent,
                &input.configured,
                &input.installed,
                input.saved.as_ref(),
                root,
            )
            .await;
        self.ensure_plugins_unchanged(agent, input.plugins_listed_at)?;
        let pins = pins?;
        let skills = input.plan_pins.plugins(&pins);
        if !pins.guides.is_empty() || !skills.is_empty() {
            add_pins(spec, |selection| {
                selection.pinned_plugins = pins.guides.clone();
                selection.pinned_skills.extend(skills);
            })?;
        }
        input.guard.signature.plugin_pins = pins.signature();
        Ok(())
    }

    /// Discard a plan whose plugin skills were listed before a grant or a
    /// plugin's skills changed, and have the head's plan composed again.
    pub(crate) fn ensure_plugins_unchanged(
        &self,
        agent: &str,
        listed_at: Option<u64>,
    ) -> Result<(), ErrorBody> {
        if listed_at.is_none_or(|listed| listed == crate::plugin_access::generation(agent)) {
            return Ok(());
        }
        self.request_runner_head_recompose(agent);
        Err(refusal("configuration_changed"))
    }
}

/// Whether the plan meets a mandatory capability, with a tool or with hooks.
fn meets(spec: &PlanSpec, modules: &[Value], tag: &str) -> bool {
    tools_meet(spec, tag) || matches!(hooks_meet(spec, modules, tag), Some(Ok(())))
}

/// Why the person's answer alone keeps a mandatory capability unmet.
fn not_allowed(spec: &PlanSpec, modules: &[Value], tag: &str) -> Option<Unserved> {
    if meets(spec, modules, tag) {
        return None;
    }
    let policy = spec.module_hooks.policy.as_ref()?;
    policy.missing_permission(modules, tag)
}

/// Whether the plan is composed without `tag` because its Fonso will be held.
fn held_for(spec: &PlanSpec, modules: &[Value], tag: &str) -> bool {
    spec.module_hooks.missing.is_some() && not_allowed(spec, modules, tag).is_some()
}

/// Edit the pins in the plan's prompt text item. Pins alone must not filter an
/// otherwise unconfigured head's tools, so a new selection covers only the
/// runner-served providers.
fn add_pins(spec: &mut PlanSpec, edit: impl FnOnce(&mut HeadSelection)) -> Result<(), ErrorBody> {
    let Some(item) = spec
        .system_text_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.provider))
    else {
        return Ok(());
    };
    let mut selection = HeadSelection::parse(item.params.get(PARAM))?.unwrap_or_else(|| {
        let mut selection = HeadSelection::default();
        selection.runner_providers_only = true;
        selection
    });
    edit(&mut selection);
    item.params.insert(PARAM.to_owned(), json!(selection));
    Ok(())
}

fn preserve_runner_exclusions(spec: &PlanSpec, providers: &mut BTreeMap<String, Provider>) {
    use prefrontal_base::runner_head_tools::{
        CEREBELLUM_HEAD_PROVIDER, OMIT_HEAD_TOOLS_PARAM, PRESET,
    };

    let Some(core) = spec.tool_items.iter().find(|tool| {
        prefrontal_core::is_self(&tool.item.provider) && tool.item.preset.as_deref() == Some(PRESET)
    }) else {
        return;
    };
    // The direct owner items have already applied these choices.
    let blocked: BTreeSet<_> = core
        .item
        .params
        .get(OMIT_HEAD_TOOLS_PARAM)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    providers.retain(|module, provider| {
        if prefrontal_core::is_self(module)
            || module == CEREBELLUM_HEAD_PROVIDER
            || !provider
                .manifest
                .tools
                .iter()
                .any(|tool| blocked.contains(tool.name.as_str()))
        {
            return true;
        }
        if !provider.tools_param {
            // This provider cannot exclude a tool from its catalog request.
            // Keep any already-composed item, but don't add an unfiltered one.
            return false;
        }
        provider
            .manifest
            .tools
            .retain(|tool| !blocked.contains(tool.name.as_str()));
        provider.manifest.catalog_tools.retain(|tool| {
            !tool["name"]
                .as_str()
                .is_some_and(|name| blocked.contains(name))
        });
        true
    });
}

fn configured_capabilities<'a>(
    lists: &'a PersonaLists,
    stored: &'a [AgentConfigurationItem],
) -> BTreeSet<&'a str> {
    lists
        .capabilities
        .iter()
        .map(|item| item.capability.as_str())
        .chain(
            stored
                .iter()
                .filter(|item| item.kind == ConfigurationItemKind::Capability)
                .map(|item| item.item_id.as_str()),
        )
        .collect()
}

async fn provider_catalogs<P: PreflightPort>(
    spec: &PlanSpec,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    defaults: Option<&BTreeSet<&str>>,
) -> BTreeMap<String, Provider> {
    observed_provider_catalogs(spec, preflighter, modules, root, defaults)
        .await
        .0
}

/// The providers' catalogs, and the providers whose failed read doesn't show
/// that they withdrew their tools.
async fn observed_provider_catalogs<P: PreflightPort>(
    spec: &PlanSpec,
    preflighter: &Preflighter<P>,
    modules: &[Value],
    root: &Path,
    defaults: Option<&BTreeSet<&str>>,
) -> (BTreeMap<String, Provider>, ProviderObservations) {
    use prefrontal_base::runner_head_tools::{
        has_plexus_head_search_capability, is_cerebellum_head_tool, is_plexus_head_search,
        PLEXUS_HEAD_PROVIDER,
    };
    let existing: BTreeMap<_, _> = spec
        .tool_items
        .iter()
        .map(|item| (item.item.provider.as_str(), &item.item))
        .collect();
    let runner_head = runner_head(spec);
    let plexus_names: BTreeSet<_> = spec
        .tool_definitions
        .iter()
        .filter(|(_, tool)| {
            tool["module"] == PLEXUS_HEAD_PROVIDER && has_plexus_head_search_capability(tool)
        })
        .map(|(name, _)| name.as_str())
        .collect();
    let names: BTreeSet<_> = existing
        .keys()
        .copied()
        .chain(
            modules
                .iter()
                .filter_map(|module| module["module_id"].as_str())
                .filter(|module| catalog_claims_tool_provider(modules, module)),
        )
        .collect();
    let mut tasks = FuturesUnordered::new();
    for module in names {
        // Existing direct providers retain their exact filters. Another provider is
        // asked for its tools, because its entry in the service doesn't carry their tags.
        let wanted = defaults.filter(|_| !runner_served_provider(module));
        if wanted.is_some_and(|tags| tags.is_empty() || existing.contains_key(module)) {
            continue;
        }
        let existing = existing.get(module).copied();
        let plexus_names = &plexus_names;
        tasks.push(async move {
            let failed = |stage, error| {
                (
                    module.to_owned(),
                    ProviderObservation::failed(stage, &error),
                )
            };
            let runner_served = runner_head && runner_served_provider(module);
            if prefrontal_core::is_self(&module) || runner_served {
                // Core and the runner-served providers use the item already
                // admitted to this spec. If there is no item, skip the provider.
                let Some(item) = existing.cloned() else {
                    return Ok(None);
                };
                let definitions: Vec<_> = spec
                    .tool_definitions
                    .values()
                    .filter(|tool| tool["module"] == module)
                    .collect();
                let Ok(manifest) = manifest_from_answer(module, &json!({"tools": definitions}))
                else {
                    return Ok(None);
                };
                return Ok(Some((
                    module.to_owned(),
                    Provider {
                        item,
                        manifest,
                        tools_param: false,
                        direct_param: runner_served,
                        omit_param: preflighter.cache.omits_unserved_tools(module),
                        retained: false,
                    },
                )));
            }
            match preflighter.discovery(modules, module, root).await {
                Ok(Discovery::Confirmed) => {}
                Ok(_) => return Ok(None),
                Err(error) => return Err(failed("role.describe", error)),
            }
            let (item, mut manifest) = if let Some(item) = existing {
                let manifest = preflighter
                    .manifest(
                        module,
                        root,
                        item.preset.as_deref().unwrap_or_default(),
                        &item.params,
                        false,
                    )
                    .await
                    .map_err(|error| failed("tool.catalog", error))?;
                (item.clone(), manifest)
            } else {
                let default = preflighter
                    .manifest(module, root, "", &Map::new(), false)
                    .await
                    .map_err(|error| failed("tool.catalog", error))?;
                if let Some(preset) =
                    preflighter.listed_preset(module, &default, SessionKind::Head.role_preset())
                {
                    let params = preflighter.catalog_params(module, &Map::new());
                    let manifest = preflighter
                        .manifest(module, root, preset, &params, false)
                        .await
                        .map_err(|error| failed("tool.catalog", error))?;
                    (
                        PlanItem::new(module, preset, Value::Object(params)),
                        manifest,
                    )
                } else {
                    (
                        PlanItem {
                            provider: module.to_owned(),
                            preset: None,
                            params: Map::new(),
                            optional: false,
                        },
                        default,
                    )
                }
            };
            let serves = |tags: &BTreeSet<&str>| {
                let mut served = manifest.tools.iter().flat_map(|tool| &tool.capabilities);
                served.any(|tag| tags.contains(tag.as_str()))
            };
            if wanted.is_some_and(|tags| !serves(tags)) {
                return Ok(None);
            }
            let tools_param = preflighter.cache.role_supports(module, CATALOG_TOOLS);
            let reserved = |name: &str| {
                is_plexus_head_search(name)
                    || is_cerebellum_head_tool(name)
                    || plexus_names.contains(name)
            };
            if runner_head && manifest.tools.iter().any(|tool| reserved(&tool.name)) {
                if !tools_param {
                    return Ok(None);
                }
                manifest.tools.retain(|tool| !reserved(&tool.name));
                manifest
                    .catalog_tools
                    .retain(|tool| !tool["name"].as_str().is_some_and(reserved));
            }
            let direct_param =
                tools_param && preflighter.cache.role_supports(module, CATALOG_DIRECT);
            let omit_param = tools_param && preflighter.cache.omits_unserved_tools(module);
            Ok(Some((
                module.to_owned(),
                Provider {
                    item,
                    manifest,
                    tools_param,
                    direct_param,
                    omit_param,
                    retained: false,
                },
            )))
        });
    }
    let mut catalogs = BTreeMap::new();
    let mut inconclusive = ProviderObservations::new();
    while let Some(result) = tasks.next().await {
        match result {
            Ok(provider) => catalogs.extend(provider),
            Err((module, observation)) => {
                if matches!(observation, ProviderObservation::Unavailable { .. }) {
                    inconclusive.insert(module, observation);
                }
            }
        }
    }
    (catalogs, inconclusive)
}

impl Provider {
    fn runner_request(&self, names: &BTreeSet<String>) -> PlanItem {
        use prefrontal_base::runner_head_tools::{
            is_plexus_head_search_capability, CEREBELLUM_HEAD_PROVIDER,
        };
        let mut item = self.item.clone();
        if item.provider == CEREBELLUM_HEAD_PROVIDER {
            // Keep Cerebellum's scope-wide tools list; change only the direct
            // filter that controls which tools the catalog returns.
            item.params.insert("direct".into(), json!(names));
        } else {
            // Plexus's tools filter selects the response; capabilities still
            // describes the search capabilities requested by the head.
            let tags: BTreeSet<_> = self
                .manifest
                .tools
                .iter()
                .filter(|tool| names.contains(&tool.name))
                .flat_map(|tool| tool.capabilities.iter().map(String::as_str))
                .filter(|tag| is_plexus_head_search_capability(tag))
                .collect();
            item.params.insert("capabilities".into(), json!(tags));
            item.params.insert("tools".into(), json!(names));
            omit_unserved_tools(&mut item.params, self.omit_param);
        }
        item
    }

    fn select_capabilities(
        &self,
        selection: &HeadSelection,
    ) -> (BTreeSet<String>, BTreeSet<String>) {
        let mut checked = BTreeSet::new();
        let mut direct = BTreeSet::new();
        for capability in selection
            .capabilities
            .values()
            .filter(|capability| capability.provider.as_deref() == Some(&self.item.provider))
        {
            checked.extend(capability.tools.iter().cloned());
            if capability.delivery == ConfigurationDelivery::Direct || !self.direct_param {
                direct.extend(capability.tools.iter().cloned());
            }
        }
        (checked, direct)
    }

    fn select(&self, selection: &HeadSelection) -> (BTreeSet<String>, BTreeSet<String>) {
        let (mut checked, mut direct) = self.select_capabilities(selection);
        for tool in &self.manifest.tools {
            if magic_context_required(&self.item.provider, &tool.name) {
                checked.insert(tool.name.clone());
                direct.insert(tool.name.clone());
            }
        }
        (checked, direct)
    }

    fn request(
        &self,
        checked: &BTreeSet<String>,
        direct: &BTreeSet<String>,
    ) -> Result<PlanItem, ErrorBody> {
        let mut item = self.item.clone();
        if self.tools_param {
            item.params.insert("tools".into(), json!(checked));
            omit_unserved_tools(&mut item.params, self.omit_param);
            if self.direct_param {
                item.params.insert("direct".into(), json!(direct));
                catalog::check_direct_param(&item.params)?;
            }
        }
        Ok(item)
    }

    async fn fetch_selected<P: PreflightPort>(
        self,
        preflighter: &Preflighter<P>,
        root: &Path,
        item: &PlanItem,
        direct: &BTreeSet<String>,
    ) -> Result<Manifest, ErrorBody> {
        if self.retained {
            return Ok(self.recorded_answer(direct));
        }
        let module = &item.provider;
        let answer = if self.tools_param {
            preflighter
                .manifest(
                    module,
                    root,
                    item.preset.as_deref().unwrap_or_default(),
                    &item.params,
                    false,
                )
                .await
                .map_err(|error| {
                    ErrorBody::new("runner_head_plan_unavailable", error.to_string())
                })?
        } else {
            self.manifest
        };
        let actual: BTreeSet<_> = answer.tools.iter().map(|tool| tool.name.as_str()).collect();
        if actual.len() != answer.tools.len()
            || !actual
                .into_iter()
                .eq(served_direct(direct, &answer.omitted))
        {
            return Err(catalog_selection_mismatch(module));
        }
        Ok(answer)
    }
}

/// The direct tools a catalog reply should hold: every requested direct name
/// except those the provider reported in `omitted` because it no longer
/// serves them.
fn served_direct<'a>(
    direct: &'a BTreeSet<String>,
    omitted: &'a [String],
) -> impl Iterator<Item = &'a str> {
    direct
        .iter()
        .filter(|name| !omitted.contains(name))
        .map(String::as_str)
}

fn catalog_selection_mismatch(module: &str) -> ErrorBody {
    ErrorBody::new(
        "head_catalog_selection_mismatch",
        "A tool provider answered with a different set of direct tools than this head's configuration asked for, so the plan wasn't built.",
    )
    .with_detail(json!({"provider": module}))
}

async fn apply_runner_provider<P: PreflightPort>(
    spec: &mut PlanSpec,
    preflighter: &Preflighter<P>,
    root: &Path,
    provider: &Provider,
    legacy_defaults: Option<&BTreeSet<&str>>,
    selection: &mut HeadSelection,
) -> Result<(), ErrorBody> {
    let module = provider.item.provider.as_str();
    let Some(index) = spec
        .tool_items
        .iter()
        .position(|tool| tool.item.provider == module)
    else {
        return Ok(());
    };
    let (mut checked, mut direct) = provider.select(selection);
    if let Some(configured) = legacy_defaults {
        for tool in &provider.manifest.tools {
            if !tool
                .capabilities
                .iter()
                .any(|tag| configured.contains(tag.as_str()))
            {
                checked.insert(tool.name.clone());
                direct.insert(tool.name.clone());
            }
        }
    }
    if checked != direct {
        selection.providers.insert(
            module.to_owned(),
            CatalogPreset::from_item(&provider.runner_request(&checked)),
        );
    }
    let original = &spec.tool_items[index].tools;
    if original.len() == direct.len() && original.iter().all(|tool| direct.contains(&tool.name)) {
        return Ok(());
    }
    spec.provider_fingerprints.remove(module);
    if let Some(upfront) = spec.tool_upfront.get_mut(module) {
        upfront.retain(|name| direct.contains(name));
    }
    if direct.is_empty() {
        spec.tool_items.remove(index);
        spec.system_text_items
            .retain(|item| item.provider != module);
        return Ok(());
    }
    let item = provider.runner_request(&direct);
    if provider.retained {
        spec.tool_items[index] = ToolItem {
            item,
            tools: provider.recorded_answer(&direct).tools,
        };
        return Ok(());
    }
    let answer = preflighter
        .manifest(
            module,
            root,
            item.preset.as_deref().unwrap_or_default(),
            &item.params,
            false,
        )
        .await
        .map_err(|error| ErrorBody::new("runner_head_plan_unavailable", error.to_string()))?;
    let actual: BTreeSet<_> = answer.tools.iter().map(|tool| tool.name.as_str()).collect();
    if module == prefrontal_base::runner_head_tools::PLEXUS_HEAD_PROVIDER {
        let tags = item.params["capabilities"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        if prefrontal_base::runner_head_tools::plexus_search_names(&answer.tools, &tags, true)
            .is_none()
        {
            return Err(catalog_selection_mismatch(module));
        }
    }
    if actual.len() != answer.tools.len()
        || !actual
            .into_iter()
            .eq(served_direct(&direct, &answer.omitted))
        || answer.catalog_tools.iter().any(|tool| {
            !prefrontal_base::runner_head_tools::valid_plexus_search_descriptor(tool)
                || tool["modes"]
                    .as_array()
                    .is_some_and(|modes| !modes.iter().any(|mode| mode == "classic"))
                || (module == prefrontal_base::runner_head_tools::CEREBELLUM_HEAD_PROVIDER
                    && !cortexkit_role_tool_provider::lint_input_schema(&tool["input_schema"])
                        .is_empty())
        })
    {
        return Err(catalog_selection_mismatch(module));
    }
    if let Some(fingerprint) = answer.fingerprint() {
        spec.provider_fingerprints
            .insert(module.to_owned(), fingerprint);
    }
    tool_definitions::add(&mut spec.tool_definitions, module, &answer.catalog_tools);
    spec.tool_items[index] = ToolItem {
        item,
        tools: answer.tools,
    };
    Ok(())
}

fn retain_most_visible_tools(selection: &mut HeadSelection) {
    use ConfigurationDelivery::{Direct, Pinned, Search};

    // A provider can list the same tool under several capability rows. Assign
    // it once, in delivery priority order, using tag order to break ties.
    let mut claimed: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for delivery in [Direct, Pinned, Search] {
        for selected in selection
            .capabilities
            .values_mut()
            .filter(|selected| selected.delivery == delivery)
        {
            if let Some(provider) = &selected.provider {
                let names = claimed.entry(provider.clone()).or_default();
                selected.tools.retain(|name| names.insert(name.clone()));
            }
        }
    }
}

fn keep_programs_direct(providers: &BTreeMap<String, Provider>, selection: &mut HeadSelection) {
    if !selection
        .capabilities
        .values()
        .any(|item| item.delivery != ConfigurationDelivery::Direct && !item.tools.is_empty())
        && selection.pinned_skills.is_empty()
    {
        return;
    }
    let tag = prefrontal_base::persona::tool_gate::CODEMODE_CAPABILITY;
    let chosen = selection
        .capabilities
        .get(tag)
        .and_then(|item| item.provider.as_deref());
    let preferred = chosen
        .and_then(|module| providers.get_key_value(module))
        .or_else(|| providers.get_key_value("basal"));
    for (module, provider) in preferred.into_iter().chain(providers.iter()) {
        let tools: BTreeSet<_> = provider
            .manifest
            .tools
            .iter()
            .filter(|tool| tool.capabilities.iter().any(|capability| capability == tag))
            .map(|tool| tool.name.clone())
            .collect();
        if !tools.is_empty() {
            selection.capabilities.insert(
                tag.into(),
                SelectedCapability {
                    provider: Some(module.clone()),
                    delivery: ConfigurationDelivery::Direct,
                    state: CapabilityState::Served,
                    tools,
                    title: None,
                },
            );
            retain_most_visible_tools(selection);
            return;
        }
    }
}

async fn apply_selection<P: PreflightPort>(
    spec: &mut PlanSpec,
    preflighter: &Preflighter<P>,
    root: &Path,
    mut providers: BTreeMap<String, Provider>,
    configured: &BTreeSet<&str>,
    selection: &mut HeadSelection,
    strict_tools: bool,
) -> Result<(), ErrorBody> {
    // Installing a searchable skill or a flow does not change tool permissions.
    if !strict_tools && configured.is_empty() && selection.pinned_skills.is_empty() {
        return Ok(());
    }
    providers.retain(|module, provider| {
        if provider.direct_param
            || spec
                .tool_items
                .iter()
                .any(|tool| tool.item.provider == *module)
        {
            return true;
        }
        // A new provider must be able to serve only tools the head's configuration
        // enables, and leave Pinned and Search tools out of the direct catalog.
        let before = selection.capabilities.len();
        selection.capabilities.retain(|_, capability| {
            capability.provider.as_ref() != Some(module) || capability.tools.is_empty()
        });
        if selection.capabilities.len() != before {
            preflighter.log_provider_skip(
                module,
                "head_configuration",
                SessionKind::Head.role_preset(),
                "rule=configured_provider_requires_catalog_tools_and_direct",
            );
        }
        false
    });
    retain_most_visible_tools(selection);
    keep_programs_direct(&providers, selection);
    let mut owners = BTreeMap::new();
    let runner_head = runner_head(spec);
    for (module, provider) in providers {
        if runner_head && runner_served_provider(&module) {
            let legacy_defaults = (!strict_tools).then_some(configured);
            apply_runner_provider(
                spec,
                preflighter,
                root,
                &provider,
                legacy_defaults,
                selection,
            )
            .await?;
            continue;
        }
        let (mut checked, mut direct) = provider.select(selection);
        if !checked.is_empty() {
            let mut params = provider.item.params.clone();
            remove_tools_param(&mut params);
            params.remove("direct");
            selection.providers.insert(
                module.clone(),
                CatalogPreset {
                    preset: provider.item.preset.clone(),
                    params,
                },
            );
        }
        let index = spec
            .tool_items
            .iter()
            .position(|tool| tool.item.provider == module);
        if let Some(index) = index {
            let keep_defaults =
                !strict_tools || prefrontal_core::is_self(&module) || module == "magic-context";
            if keep_defaults && !provider.tools_param {
                continue;
            }
            if keep_defaults
                && !provider.manifest.tools.iter().any(|tool| {
                    tool.capabilities
                        .iter()
                        .any(|tag| configured.contains(tag.as_str()))
                })
            {
                // Keep default tools for providers without capability choices.
                // A tool added to run programs must not replace those defaults.
                let defaults: BTreeSet<_> = spec.tool_items[index]
                    .tools
                    .iter()
                    .map(|tool| tool.name.clone())
                    .collect();
                if direct.is_subset(&defaults) {
                    continue;
                }
                checked.extend(defaults.iter().cloned());
                direct.extend(defaults);
            }
            if !keep_defaults {
                // Keep default untagged tools such as `status` in older Agent
                // Foundational Toolkit catalogs because the Tools page cannot restore them.
                let untagged = spec.tool_items[index]
                    .tools
                    .iter()
                    .filter(|tool| tool.capabilities.is_empty())
                    .map(|tool| tool.name.clone());
                direct.extend(untagged);
                checked.extend(direct.iter().cloned());
                if !provider.tools_param
                    && !checked.is_empty()
                    && provider
                        .manifest
                        .tools
                        .iter()
                        .any(|tool| !direct.contains(&tool.name))
                {
                    return Err(catalog_selection_mismatch(&module));
                }
                spec.tool_definitions
                    .retain(|name, tool| tool["module"] != module || checked.contains(name));
            }
        }
        if checked.is_empty() {
            if let Some(index) = index {
                spec.tool_items.remove(index);
                // With no tool item the runner would fetch the text without
                // tool filters, so it could describe the provider's full catalog.
                spec.system_text_items
                    .retain(|item| item.provider != module);
                spec.provider_fingerprints.remove(&module);
                spec.tool_upfront.remove(&module);
            }
            continue;
        }
        let item = provider.request(&checked, &direct)?;
        if provider.tools_param {
            // The runner's manifest returns only direct tools. A codemode
            // program instead uses the full preset filtered to checked tools.
            let deferred: Vec<_> = provider
                .manifest
                .catalog_tools
                .iter()
                .filter(|tool| {
                    tool["name"]
                        .as_str()
                        .is_some_and(|name| checked.contains(name) && !direct.contains(name))
                })
                .cloned()
                .collect();
            tool_definitions::add(&mut spec.tool_definitions, &module, &deferred);
        }
        let manifest = if provider.tools_param {
            provider
                .fetch_selected(preflighter, root, &item, &direct)
                .await?
        } else {
            provider.manifest
        };
        if let Some(fingerprint) = manifest.fingerprint() {
            spec.provider_fingerprints
                .insert(module.clone(), fingerprint);
        }
        tool_definitions::add(&mut spec.tool_definitions, &module, &manifest.catalog_tools);
        if let Some(upfront) = spec.tool_upfront.get_mut(&module) {
            upfront.retain(|name| direct.contains(name));
        }
        let tool_item = ToolItem {
            item,
            tools: manifest.tools,
        };
        if let Some(index) = index {
            spec.tool_items[index] = tool_item;
        } else {
            spec.tool_items.push(tool_item);
        }
    }
    for (module, names) in spec.tool_items.iter().map(|item| {
        (
            &item.item.provider,
            item.tools.iter().map(|tool| &tool.name),
        )
    }) {
        for name in names {
            if owners.insert(name, module).is_some_and(|old| old != module) {
                return Err(refusal("tool_name_clash"));
            }
        }
    }
    if let Some(item) = spec
        .system_text_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.provider))
    {
        selection.resolve_relay_pin_titles(preflighter, root).await;
        item.params.insert(PARAM.to_owned(), json!(selection));
    }
    Ok(())
}
