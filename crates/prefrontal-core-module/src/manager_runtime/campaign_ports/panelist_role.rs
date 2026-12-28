use std::future::Future;
use std::path::{Path, PathBuf};

use prefrontal_core::campaign::{CampaignRolePinRecord, CampaignStore};
use prefrontal_core::consult::{ConsultRecord, ConsultStore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::ManagerRuntime;
use crate::campaign::PanelistMaterial;
use crate::catalog_consumer::PersonaRoleReadState;
use crate::fetch_plan::capability::{self, ProviderCatalog};
use crate::forwarding_provider::{worker_catalog_tool, ServedTools};
use crate::persona::context::{dispatch_context, DispatchContextInputs};
use crate::persona::ops::campaign_role_material;
use crate::persona::role::contract::workers::{worker_contract, ResultChannel};
use crate::persona::role::good::ComposedSourceSnapshot;
use crate::persona::role::launch::{
    CatalogLaunchMaterial, CatalogRoleLaunch, WorkerRoleChoice, WorkerRoleSource,
};
use crate::persona::role::pin::material::PinnedRoleMaterial;
use crate::persona::wire::{codes, AuthenticatedActor, WireError};
use prefrontal_campaign::campaign::CatalogPanelistGrant;
use prefrontal_campaign::seat_record::{seat_record_tool_declaration, SeatRecordTool};

const PANELIST: &str = "athena.panel_member";
const CONTRACT: &str = "prefrontal/panelist@1";

/// Keep the worker-role choice beside its source bytes without a new column.
#[derive(Serialize, Deserialize)]
struct PanelistCapture {
    #[serde(flatten)]
    source: ComposedSourceSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    worker_role: Option<WorkerRoleChoice>,
}

impl PanelistCapture {
    fn frozen_choice(&self) -> Option<WorkerRoleChoice> {
        self.worker_role.clone().or_else(|| {
            (self.source.role == PANELIST && self.source.is_embedded_only()).then(builtin_choice)
        })
    }
}

fn builtin_choice() -> WorkerRoleChoice {
    WorkerRoleChoice {
        id: worker_contract(CONTRACT).unwrap().builtin_choice_id.into(),
        digest: None,
        source: WorkerRoleSource::Builtin,
        agent_id: None,
    }
}

impl ManagerRuntime {
    pub(super) async fn resolve_panelist_material(
        &self,
        consult: &ConsultRecord,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        submit_tool: bool,
        harness: &str,
    ) -> Result<PanelistMaterial, WireError> {
        self.resolve_panelist_with(
            consult,
            provider,
            model_id,
            variant,
            submit_tool,
            harness,
            |root| async move { self.panelist_tool_catalog(&root).await },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn resolve_panelist_with<F>(
        &self,
        consult: &ConsultRecord,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        submit_tool: bool,
        harness: &str,
        discover_tools: impl Fn(PathBuf) -> F,
    ) -> Result<PanelistMaterial, WireError>
    where
        F: Future<Output = Result<(Vec<ProviderCatalog>, Vec<Value>), WireError>>,
    {
        let contract = worker_contract(CONTRACT).expect("registered panelist contract");
        let mut caller_session = consult.caller_session.clone();
        if caller_session.is_none() {
            if let Some(parent_id) = &consult.parent_consult_id {
                caller_session = self
                    .store
                    .get_consult(parent_id)
                    .map_err(store_failure)?
                    .and_then(|parent| parent.caller_session);
            }
        }
        let mut agent_id = caller_session
            .as_deref()
            .and_then(|session| crate::entorhinal_sessions::initiating_agent(&self.store, session));
        let consult_id = &consult.consult_id;
        let load = || {
            self.store
                .get_campaign_role_pin(consult_id, PANELIST)
                .map_err(store_failure)
        };
        let mut previous = load()?;
        let mut capture = read_capture(previous.as_ref())?;
        if agent_id.is_none() {
            agent_id = capture
                .as_ref()
                .and_then(|capture| capture.worker_role.as_ref()?.agent_id.clone());
        }
        let catalog = self.persona.catalog_consumer();
        let mut installed = match catalog {
            Some(catalog) => {
                let agent = agent_id.as_deref();
                let roles = catalog.wait_for_worker_roles(contract, agent);
                if agent.is_some_and(|agent| {
                    catalog.persona_role_read_state(agent) != PersonaRoleReadState::Read
                }) {
                    // A recovered panelist may need its configured persona before the owner reconnects.
                    tokio::pin!(roles);
                    Some(tokio::select! {
                        roles = &mut roles => roles?,
                        _ = catalog.read_install_target() => roles.await?,
                    })
                } else {
                    Some(roles.await?)
                }
            }
            // Fixtures without catalog transport model a completed read that found no roles.
            // The built program refuses here even in a test build.
            #[cfg(any(test, feature = "test-support"))]
            None if prefrontal_base::test_mode::active() => None,
            None => {
                return Err(WireError::new(
                    crate::catalog_consumer::CATALOG_ROLES_UNAVAILABLE,
                    "Prefrontal isn't connected to the installed worker roles yet, so it can't tell which role this panel seat uses. Retry in a few seconds.",
                )
                .retryable()
                .with_details(json!({"retry_after_ms": 5000})))
            }
        };
        let root = Path::new(&consult.caller_directory);
        let correlation = format!("campaign:{consult_id}");
        let mut facts = dispatch_context(DispatchContextInputs {
            role: PANELIST,
            workload: "athena",
            provider: Some(provider),
            model_id: Some(model_id),
            variant,
            model_family: None,
            tools: &[],
            mcp: &[],
            project_id: None,
            workspace_id: None,
            iq: 100,
            eq: 90,
            harness_override: Some("broca"),
            substrate_project_id: None,
        });
        loop {
            let frozen = capture.as_ref().and_then(PanelistCapture::frozen_choice);
            let (choice, launch) =
                if let Some((catalog, installed)) = catalog.zip(installed.as_deref()) {
                    let selection = catalog.select_worker_role(
                        contract,
                        installed,
                        agent_id.as_deref(),
                        frozen.as_ref(),
                    )?;
                    let launch = catalog.catalog_role_launch(&selection)?;
                    (selection.choice, launch)
                } else {
                    (builtin_choice(), None)
                };
            let keeps_pin = frozen.as_ref() == Some(&choice);
            let (result, new_pin, good) = if let Some(launch) = launch {
                let retained = capture
                    .as_ref()
                    .map(|capture| &capture.source)
                    .filter(|_| keeps_pin);
                let mut catalog_facts = facts.clone();
                catalog_facts["agent"]["agent_id"] = json!(agent_id);
                catalog_facts["harness"]["id"] = json!(harness);
                let (providers, modules) = discover_tools(root.to_path_buf()).await?;
                let material = compose_catalog_panelist(
                    &launch,
                    &catalog_facts,
                    retained,
                    submit_tool,
                    &providers,
                    &modules,
                )?;
                let role = material.material;
                let mut tools = Vec::new();
                let mut grants = std::collections::BTreeMap::new();
                for (name, (declaration, grant)) in material.tools {
                    tools.push(declaration);
                    if let Some(grant) = grant {
                        grants.insert(name, grant);
                    }
                }
                let mut pin = PinnedRoleMaterial::new(
                    PANELIST,
                    role.source_revision_hash(),
                    "catalog",
                    role.context_hash(),
                    role.contract_hash(),
                    role.material_hash(),
                    role.fixed_prefix(),
                    super::now_ms(),
                )
                .as_campaign_record(consult_id);
                pin.source_capture_json = Some(material.capture.to_json());
                (
                    PanelistMaterial {
                        role,
                        tools,
                        grants,
                    },
                    pin,
                    None,
                )
            } else if keeps_pin {
                // Resume the built-in prompt as stored, updating it only if its contract changed.
                let role = self
                    .resolve_role_material_for_dispatch_with_submit_tool(
                        PANELIST,
                        "athena",
                        provider,
                        model_id,
                        variant,
                        &[],
                        root,
                        &correlation,
                        100,
                        90,
                        submit_tool,
                    )
                    .map_err(|error| WireError::new(error.code, error.message))?;
                return Ok(PanelistMaterial {
                    role,
                    tools: Vec::new(),
                    grants: Default::default(),
                });
            } else {
                facts["harness"]["capabilities"]["submit_tool"] = json!(submit_tool);
                let params = json!({
                    "context_version": crate::persona::context::v2::PERSONA_CONTEXT_V2,
                    "kind": "role", "target": PANELIST, "context": facts,
                    "correlation": {"invocation_id": correlation},
                });
                let tool_catalog = super::tool_provider::executor_tool_catalog(&[]);
                let mut captured = None;
                campaign_role_material(
                    &AuthenticatedActor {
                        session_id: "role-dispatch".into(),
                        person: false,
                    },
                    &params,
                    &self.store,
                    root,
                    &tool_catalog,
                    consult_id,
                    Some(&mut captured),
                    None,
                )?;
                let captured = captured.expect("built-in resolution captured its source");
                let role = PinnedRoleMaterial::from(captured.pin.clone())
                    .to_role_material()
                    .expect("panelist is in the role inventory");
                (
                    PanelistMaterial {
                        role,
                        tools: Vec::new(),
                        grants: Default::default(),
                    },
                    captured.pin,
                    captured.good_revision,
                )
            };
            if keeps_pin || self.save_panelist_pin(previous.as_ref(), new_pin, choice)? {
                if let Some(good) = good {
                    crate::persona::role::retention::publish_good_revision(&self.store, good);
                }
                return Ok(result);
            }
            // Another launcher published first. Re-evaluate its choice without waiting again.
            previous = load()?;
            capture = read_capture(previous.as_ref())?;
            installed = catalog.map(|catalog| catalog.installed_roles());
        }
    }

    fn save_panelist_pin(
        &self,
        previous: Option<&CampaignRolePinRecord>,
        mut pin: CampaignRolePinRecord,
        choice: WorkerRoleChoice,
    ) -> Result<bool, WireError> {
        let mut capture = read_capture(Some(&pin))?.expect("new panelist pin has source");
        capture.worker_role = Some(choice);
        pin.source_capture_json = Some(serde_json::to_string(&capture).map_err(store_failure)?);
        if let Some(previous) = previous {
            return self
                .store
                .replace_campaign_role_pin(previous, &pin)
                .map_err(store_failure);
        }
        self.store
            .persist_campaign_role_pin(&pin)
            .map_err(store_failure)?;
        let winner = self
            .store
            .get_campaign_role_pin(&pin.campaign_id, &pin.role_id)
            .map_err(store_failure)?;
        Ok(winner.as_ref() == Some(&pin))
    }

    async fn panelist_tool_catalog(
        &self,
        root: &Path,
    ) -> Result<(Vec<ProviderCatalog>, Vec<Value>), WireError> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(providers) = crate::test_runtime::panels::fixture_providers() {
            return Ok((providers, Vec::new()));
        }
        let modules = self
            .daemon_catalog_modules()
            .await
            .map_err(|error| WireError::new(error.code, error.message))?;
        let machine = self
            .store
            .get_local_machine_binding()
            .map_err(store_failure)?;
        let preflighter = crate::fetch_plan::production::shared_preflighter(
            &self.core_ctx.connection_file,
            machine.as_ref().map_or("", |machine| &machine.machine_id),
        );
        let providers = capability::discover(&preflighter, &modules, root, "", &Map::new(), true)
            .await
            .into_iter()
            .filter_map(Result::ok)
            .collect::<Vec<_>>();
        Ok((providers, modules))
    }
}

type PanelistTool = (Value, Option<CatalogPanelistGrant>);

fn compose_catalog_panelist(
    launch: &CatalogRoleLaunch,
    facts: &Value,
    retained: Option<&ComposedSourceSnapshot>,
    submit_tool: bool,
    providers: &[ProviderCatalog],
    modules: &[Value],
) -> Result<CatalogLaunchMaterial<PanelistTool>, WireError> {
    let served = ServedTools::from_catalog_modules(modules);
    let core_tools = served
        .tools()
        .iter()
        .map(|tool| tool.catalog_tool())
        .collect::<Vec<_>>();
    let channel = if submit_tool {
        ResultChannel::StructuredOutput
    } else {
        ResultChannel::Text
    };
    launch.render(
        PANELIST,
        channel,
        facts,
        retained,
        |tag| {
            let mut declarations = core_tools
                .iter()
                .filter(|tool| tool.capabilities.iter().any(|capability| capability == tag))
                .map(|tool| {
                    (
                        tool.name.clone(),
                        (
                            core_declaration(
                                serde_json::to_value(tool).expect("catalog tool serializes"),
                            ),
                            None,
                        ),
                    )
                })
                .collect::<Vec<_>>();
            for provider in providers {
                declarations.extend(provider.declarations(tag, None).into_iter().filter_map(
                    |tool| {
                        let name = tool["name"].as_str()?.to_owned();
                        let grant = CatalogPanelistGrant {
                            preset: provider.preset.clone(),
                            capability: tag.into(),
                        };
                        Some((name, (tool, Some(grant))))
                    },
                ));
            }
            // Recording is part of the structured seat contract, not a tag grant.
            // A contract declaration must not make an unserved tag look served.
            if submit_tool && !declarations.is_empty() {
                let record = SeatRecordTool::Claim;
                declarations.retain(|(name, _)| name != record.tool_name());
                declarations.push((
                    record.tool_name().into(),
                    (seat_record_tool_declaration(record), None),
                ));
            }
            declarations
        },
        |name| {
            let tool = worker_catalog_tool(name).expect("panelist contract tool is registered");
            (
                core_declaration(serde_json::to_value(tool).expect("catalog tool serializes")),
                None,
            )
        },
    )
}

fn core_declaration(tool: Value) -> Value {
    json!({
        "name": tool["name"],
        "description": tool["description"],
        "input_schema": tool.get("input_schema").unwrap_or(&tool["schema"]),
        "module": prefrontal_core::MODULE_ID,
    })
}

fn read_capture(pin: Option<&CampaignRolePinRecord>) -> Result<Option<PanelistCapture>, WireError> {
    pin.and_then(|pin| pin.source_capture_json.as_deref())
        .map(|raw| serde_json::from_str(raw).map_err(store_failure))
        .transpose()
}

fn store_failure(error: impl std::fmt::Display) -> WireError {
    WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string())
}

#[cfg(test)]
mod tests;
