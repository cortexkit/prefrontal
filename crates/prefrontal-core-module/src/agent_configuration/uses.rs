use std::collections::BTreeMap;

use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_core_store::catalog_use::{Candidate, PackageUse, Uses};
use prefrontal_core_store::AlfonsoCoreStore;
use subc_protocol::ErrorBody;

use super::{local_knowhow_inventory, model::CatalogSkills, persona, store_refusal};

pub fn catalog_use_candidate(
    store: &AlfonsoCoreStore,
    installed: &InstalledPackages,
    locked: &BTreeMap<String, String>,
    agent_id: &str,
) -> Option<Candidate> {
    candidate(store, installed, locked, agent_id)
        .inspect_err(|error| tracing::warn!(agent_id, code = %error.code, "could not resolve configured catalog uses"))
        .ok()
        .flatten()
}

fn candidate(
    store: &AlfonsoCoreStore,
    installed: &InstalledPackages,
    locked: &BTreeMap<String, String>,
    agent_id: &str,
) -> Result<Option<Candidate>, ErrorBody> {
    let inputs = store.catalog_plan_inputs(agent_id).map_err(store_refusal)?;
    let Some(agent) = store.get_agent_row(agent_id).map_err(store_refusal)? else {
        return Ok(None);
    };
    let saved = store.agent_configuration(agent_id).map_err(store_refusal)?;
    let configured = persona::configured(store, &agent, installed, saved.as_ref())?;
    let resolved = local_knowhow_inventory(store, &agent, installed, &configured, &saved)?;
    let pins = CatalogSkills::effective_rows(&resolved);
    let package_use = |package: &str| {
        locked.get(package).map(|incarnation| PackageUse {
            package: package.to_owned(),
            incarnation: incarnation.clone(),
        })
    };
    let persona = match configured.source {
        persona::Source::Catalog { .. } | persona::Source::Unready => {
            package_use(&configured.persona.id)
        }
        persona::Source::Local => None,
    };
    let skills = pins
        .surviving
        .iter()
        .filter_map(|name| {
            let package = package_use(name)?;
            // A pin from a different publication must not acquire a new incarnation
            // just because the name was reinstalled after it was staged.
            let pin = installed.pins().find(|pin| pin.name == *name)?;
            (pin.incarnation.as_ref() == Some(&package.incarnation)).then_some(package)
        })
        .collect();
    Ok(Some(Candidate {
        agent_id: agent_id.to_owned(),
        inputs,
        uses: Uses { persona, skills },
    }))
}
