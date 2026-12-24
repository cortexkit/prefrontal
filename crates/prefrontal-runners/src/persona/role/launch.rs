//! Select a worker role from loaded catalog state and compose its launch material.

use std::collections::BTreeMap;

pub use prefrontal_core::manager::task_record::{WorkerRoleChoice, WorkerRoleSource};
use serde_json::{json, Value};

use super::capture::{CapturedLayer, CapturedSourceSet};
use super::contract::catalog::{catalog_context, render_catalog_prompt};
use super::contract::contract_hash;
use super::contract::sections::{ContractSection, ROLE_TEMPLATE_INVALID};
use super::contract::workers::{ResultChannel, WorkerContract};
use super::good::ComposedSourceSnapshot;
use super::roots::{RoleLayerRoot, RoleTier};
use super::{material_from_inventory, RoleMaterial};
use crate::catalog_generation::CatalogPin;
use crate::persona::revision::sha256_hex_bytes;
use crate::persona::wire::WireError;

pub const CAPABILITY_UNAVAILABLE: &str = "capability_unavailable";

#[derive(Debug, Clone)]
pub struct WorkerRoleSelection {
    pub choice: WorkerRoleChoice,
    /// False for an unrecorded launch. True when a recorded source is no longer eligible,
    /// including when the same package and digest are now selected from another source.
    pub reselected: bool,
    pub(crate) contract: &'static WorkerContract,
    pub(crate) pin: Option<CatalogPin>,
}

pub(crate) fn select(
    contract: &'static WorkerContract,
    persona: Option<(&str, &CatalogPin)>,
    computer: Option<&CatalogPin>,
    frozen: Option<&WorkerRoleChoice>,
    frozen_persona: Option<(&str, &CatalogPin)>,
) -> WorkerRoleSelection {
    let catalog = |pin: &CatalogPin, source, agent: Option<&str>| WorkerRoleSelection {
        choice: WorkerRoleChoice {
            id: format!("{}@{}", pin.name, pin.version),
            digest: Some(pin.manifest_sha256.clone()),
            source,
            agent_id: agent.map(str::to_owned),
        },
        reselected: false,
        contract,
        pin: Some(pin.clone()),
    };
    let persona = persona.map(|(agent, pin)| catalog(pin, WorkerRoleSource::Persona, Some(agent)));
    let computer = computer.map(|pin| catalog(pin, WorkerRoleSource::Computer, None));
    let builtin = WorkerRoleSelection {
        choice: WorkerRoleChoice {
            id: contract.builtin_choice_id.into(),
            digest: None,
            source: WorkerRoleSource::Builtin,
            agent_id: None,
        },
        reselected: false,
        contract,
        pin: None,
    };
    let retained = match frozen.map(|choice| choice.source) {
        Some(WorkerRoleSource::Persona) => {
            frozen_persona.map(|(agent, pin)| catalog(pin, WorkerRoleSource::Persona, Some(agent)))
        }
        Some(WorkerRoleSource::Computer) => computer.clone(),
        Some(WorkerRoleSource::Builtin) => Some(builtin.clone()),
        None => None,
    };
    if let Some(retained) = retained.filter(|candidate| Some(&candidate.choice) == frozen) {
        return retained;
    }
    let mut selected = persona.or(computer).unwrap_or(builtin);
    selected.reselected = frozen.is_some();
    selected
}

/// Verified catalog source and its ordered tags. Discover live tag tools before rendering.
pub struct CatalogRoleLaunch {
    contract: &'static WorkerContract,
    pin: CatalogPin,
    capabilities: Vec<String>,
    prompt: String,
}

#[derive(Debug)]
pub struct CatalogLaunchMaterial<T> {
    pub material: RoleMaterial,
    pub tools: BTreeMap<String, T>,
    pub capture: ComposedSourceSnapshot,
}

impl CatalogRoleLaunch {
    pub(crate) fn new(
        selection: &WorkerRoleSelection,
        pin: CatalogPin,
        capabilities: Vec<String>,
        prompt: String,
    ) -> Self {
        Self {
            contract: selection.contract,
            pin,
            capabilities,
            prompt,
        }
    }

    /// The name and version of the package that serves this role.
    pub fn package(&self) -> (&str, &str) {
        (&self.pin.name, &self.pin.version)
    }

    pub fn capabilities(&self) -> &[String] {
        &self.capabilities
    }

    pub(crate) fn invalid_template(&self, check: &str) -> WireError {
        template_invalid(&self.pin, check)
    }

    pub(crate) fn capability_unavailable(&self, tag: &str) -> WireError {
        let role = role_name(&self.pin);
        WireError::new(
            CAPABILITY_UNAVAILABLE,
            format!("The worker role {role} needs the {tag} tools, and no module on this computer serves them right now, so the worker didn't start. Start a module that serves them, or retry once it's back."),
        ).with_details(json!({"tag": tag, "role": role}))
    }

    /// Render once for the current launch, whether or not its source was retained.
    /// Pass a capture only when replaying an eligible choice; it contains source,
    /// not a previous launch's prompt or tool declarations.
    pub fn render<T>(
        &self,
        role_id: &str,
        channel: ResultChannel,
        facts: &Value,
        retained: Option<&ComposedSourceSnapshot>,
        mut tag_tools: impl FnMut(&str) -> Vec<(String, T)>,
        mut contract_tool: impl FnMut(&'static str) -> T,
    ) -> Result<CatalogLaunchMaterial<T>, WireError> {
        let role = self
            .contract
            .builtin_roles
            .iter()
            .find(|role| role.id == role_id && role.result_channels.contains(&channel))
            .ok_or_else(|| template_invalid(&self.pin, "role_delivery_mode"))?;
        let mut tools = BTreeMap::new();
        for tag in &self.capabilities {
            let served = tag_tools(tag);
            if served.is_empty() {
                return Err(self.capability_unavailable(tag));
            }
            for (name, declaration) in served {
                if name != "submit" && name != "submit_result" {
                    tools.entry(name).or_insert(declaration);
                }
            }
        }
        for name in self.contract.tools_for(channel) {
            tools.insert(name.to_owned(), contract_tool(name));
        }
        let (material, capture) = self.render_granted(
            role.id,
            channel,
            facts,
            retained,
            tools.keys().map(String::as_str),
        )?;
        Ok(CatalogLaunchMaterial {
            material,
            tools,
            capture,
        })
    }

    /// Render after a scoped fetch plan has already checked and selected the exact tool set.
    pub(crate) fn render_granted<'a>(
        &self,
        role_id: &str,
        channel: ResultChannel,
        facts: &Value,
        retained: Option<&ComposedSourceSnapshot>,
        tool_names: impl Iterator<Item = &'a str>,
    ) -> Result<(RoleMaterial, ComposedSourceSnapshot), WireError> {
        let role = self
            .contract
            .builtin_roles
            .iter()
            .find(|role| role.id == role_id && role.result_channels.contains(&channel))
            .ok_or_else(|| template_invalid(&self.pin, "role_delivery_mode"))?;
        let mut facts = Value::Object(facts.as_object().cloned().unwrap_or_default());
        facts["tools"] = Value::Object(
            tool_names
                .map(|name| (name.to_owned(), json!(true)))
                .collect(),
        );

        let capture = self.capture(role.id);
        let source = if let Some(retained) = retained {
            if retained.role != capture.role || retained.layers != capture.layers {
                return Err(template_invalid(&self.pin, "role_capture_mismatch"));
            }
            // The retained bytes match the verified package; use today's section
            // and result channel even when the stored section hash differs.
            std::str::from_utf8(&retained.layers[0].persona_md_bytes)
                .expect("compared to UTF-8 source")
        } else {
            &self.prompt
        };
        let prompt = render_catalog_prompt(role, channel, source, &facts).map_err(|error| {
            let check = error.details["check"].as_str().unwrap_or(error.code);
            template_invalid(&self.pin, check)
        })?;
        let context = catalog_context(role, channel, &facts);
        let material = material_from_inventory(
            role.id,
            &self.pin.manifest_sha256,
            &sha256_hex_bytes(context.to_string().as_bytes()),
            &contract_hash(role.id),
            &sha256_hex_bytes(prompt.as_bytes()),
            &prompt,
        )
        .expect("each replaceable role is in the inventory");
        Ok((material, capture))
    }

    fn capture(&self, role_id: &str) -> ComposedSourceSnapshot {
        ComposedSourceSnapshot::from_capture(&CapturedSourceSet {
            role: role_id.into(),
            section_source_hash: ContractSection::for_role(role_id)
                .map(ContractSection::source_hash),
            layers: vec![CapturedLayer {
                tier: RoleTier::Catalog,
                origin: role_name(&self.pin),
                root: RoleLayerRoot::Catalog {
                    package: self.pin.name.clone(),
                    version: self.pin.version.clone(),
                    manifest_sha256: self.pin.manifest_sha256.clone(),
                },
                persona_md_bytes: self.prompt.as_bytes().to_vec(),
                fragments: BTreeMap::new(),
            }],
        })
    }
}

fn role_name(pin: &CatalogPin) -> String {
    format!("{}@{}", pin.name, pin.version)
}

pub(crate) fn template_invalid(pin: &CatalogPin, check: &str) -> WireError {
    let role = role_name(pin);
    WireError::new(
        ROLE_TEMPLATE_INVALID,
        format!("The worker role {role} fails prefrontal's launch check ({check}), so the worker didn't start. Install a version that passes, or remove it to use the built-in role."),
    )
    .with_details(json!({"role": role, "check": check}))
}

pub fn choice_template_invalid(choice: &WorkerRoleChoice, check: &str) -> WireError {
    WireError::new(
        ROLE_TEMPLATE_INVALID,
        format!("The worker role {} that this launch was admitted with changed or is gone since ({check}), so the worker didn't start. Launch it again to use the role installed now.", choice.id),
    )
        .with_details(json!({"role": choice.id, "check": check}))
}

#[cfg(test)]
mod tests;
