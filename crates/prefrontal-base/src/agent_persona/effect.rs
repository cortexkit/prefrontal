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

/// The shared instructions under the persona that wait, if they differ from those in use. The
/// persona's own version stays the same then, so comparing the choice doesn't show them.
fn waiting_base(
    in_effect: &PlanPersona,
    waiting: &PlanPersona,
    installed: &InstalledPackages,
) -> Result<Option<Persona>, ManagerOpError> {
    #[derive(Deserialize)]
    struct Payload {
        catalog_pin: Option<CatalogRevisionPin>,
    }
    let chain = |plan: &PlanPersona| {
        serde_json::from_str::<Payload>(&plan.payload_json)
            .map(|payload| payload.catalog_pin.map_or_else(Vec::new, |pin| pin.chain))
            .map_err(|_| read_error())
    };
    let used = chain(in_effect)?;
    Ok(chain(waiting)?
        .into_iter()
        .find(|base| {
            used.iter()
                .any(|used| used.name == base.name && used.version != base.version)
        })
        .map(|base| Persona::catalog_with_installed_title(base.name, base.version, installed)))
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

/// A selection, or a new version of its base, can still wait at the runner after the catalog
/// plan is recorded.
pub fn chosen_is_waiting(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
) -> Result<bool, ManagerOpError> {
    let plans = store
        .runner_head_plan_personas(&agent.agent_id)
        .map_err(|_| read_error())?;
    if let (Some(used), Some(waiting)) = (&plans.in_effect, &plans.waiting) {
        if waiting_base(used, waiting, installed)?.is_some() {
            return Ok(true);
        }
    }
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
    if let (Some(used), Some(waiting)) = (&plans.in_effect, &plans.waiting) {
        if let Some(base) = waiting_base(used, waiting, installed)? {
            reply["persona_base_pending"] = json!(base);
            if let Some(since) = waiting.requested_at_ms {
                reply["persona_base_pending"]["since_ms"] = json!(since);
            }
        }
    }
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
