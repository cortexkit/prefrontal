use prefrontal_core_store::runner_head_plan_persona::PlanPersona;

use super::*;

fn read_error() -> ManagerOpError {
    ManagerOpError::store("the agent's persona record couldn't be read")
}

fn from_plan(plan: PlanPersona, installed: &InstalledPackages) -> Result<Persona, ManagerOpError> {
    #[derive(Deserialize)]
    struct Payload {
        catalog_pin: Option<CatalogRevisionPin>,
        #[serde(default)]
        layers: Vec<crate::persona::revision::SourceLayerDigest>,
        #[serde(default)]
        manifest: Value,
    }
    let payload: Payload = serde_json::from_str(&plan.payload_json).map_err(|_| read_error())?;
    if let Some(digest) = plan.private_digest {
        use crate::persona::revision::SourceLayerKind;
        let name = payload
            .layers
            .into_iter()
            .rev()
            .find(|layer| layer.source_kind == Some(SourceLayerKind::LocalPackage))
            .map_or(plan.role, |layer| layer.logical_path);
        let title = payload.manifest["display_name"].as_str().unwrap_or(&name);
        return Ok(Persona::local(name.clone(), title.into(), digest));
    }
    Ok(match payload.catalog_pin {
        Some(pin) => {
            Persona::catalog_with_installed_title(pin.head.name, pin.head.version, installed)
        }
        None => Persona::builtin(&plan.role),
    })
}

impl Persona {
    fn same_choice(&self, other: &Self) -> bool {
        self.id == other.id && self.source == other.source
    }

    fn version(&self) -> Option<&str> {
        match &self.source {
            Source::Builtin => None,
            Source::Catalog { version, .. } => version.as_deref(),
            Source::Local { digest } => Some(digest),
        }
    }
}

fn in_effect(
    plan: Option<PlanPersona>,
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
) -> Result<Option<Persona>, ManagerOpError> {
    match plan {
        Some(plan) => from_plan(plan, installed).map(Some),
        None => legacy_current(store, agent, installed),
    }
}

/// A selection can still wait at the runner after the catalog plan is recorded.
pub fn chosen_is_waiting(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
) -> Result<bool, ManagerOpError> {
    let plans = store
        .runner_head_plan_personas(&agent.agent_id)
        .map_err(|_| read_error())?;
    let Some(effective) = in_effect(plans.in_effect, store, agent, installed)? else {
        return Ok(false);
    };
    let (chosen, _, _) = configured_choice_for_agent(store, installed, agent)?;
    Ok(!effective.same_choice(&chosen))
}

pub(crate) fn add_details(
    reply: &mut Value,
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
) -> Result<(), ManagerOpError> {
    if !is_head(agent) {
        return Ok(());
    }
    let plans = store
        .runner_head_plan_personas(&agent.agent_id)
        .map_err(|_| read_error())?;
    let Some(effective) = in_effect(plans.in_effect, store, agent, installed)? else {
        return Ok(());
    };
    let (chosen, _, _) = configured_choice_for_agent(store, installed, agent)?;
    if !effective.same_choice(&chosen) {
        let mut pending = json!(chosen);
        if let Some(plan) = plans.waiting {
            if let Some(since) = plan.requested_at_ms {
                if from_plan(plan, installed)?.same_choice(&chosen) {
                    pending["since_ms"] = json!(since);
                }
            }
        }
        reply["persona_pending"] = pending;
    }
    reply["persona"] = json!(effective);
    Ok(())
}

/// A configuration page edits the chosen persona, not necessarily the one the runner uses.
pub fn in_effect_if_different(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
    chosen: &str,
    chosen_version: Option<&str>,
) -> Result<Option<Value>, ManagerOpError> {
    let plans = store
        .runner_head_plan_personas(&agent.agent_id)
        .map_err(|_| read_error())?;
    let effective = in_effect(plans.in_effect, store, agent, installed)?;
    Ok(effective
        .filter(|persona| persona.id != chosen || persona.version() != chosen_version)
        .map(|persona| json!({"id": persona.id, "title": persona.title, "version": persona.version()})))
}
