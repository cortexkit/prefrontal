//! Operator reads of a head's current persona and local picker choices.

use prefrontal_core_store::agent_registry::{AgentRole, AgentRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::catalog_blob::BlobCache;
use crate::catalog_generation::PackageKind;
use crate::catalog_install::InstalledPackages;
use crate::catalog_package_persona::cached_summary;
use crate::op_error::ManagerOpError;
use crate::persona::catalog::loader::{head_persona_package, DEFAULT_HEAD_PERSONA};
use crate::persona::revision::CatalogRevisionPin;

mod effect;
pub(crate) use effect::add_details;
pub use effect::{chosen_is_waiting, in_effect_if_different};

pub const CHOICES_OP: &str = "agent.persona_choices";

#[derive(PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Source {
    Builtin,
    Catalog {
        package: String,
        version: Option<String>,
    },
    Local {
        digest: String,
    },
}

#[derive(PartialEq, Serialize)]
pub(crate) struct Persona {
    id: String,
    title: String,
    source: Source,
}

impl Persona {
    fn builtin(role: &str) -> Self {
        Self {
            id: role.into(),
            title: if role == "swe-head" { "SWE head" } else { role }.into(),
            source: Source::Builtin,
        }
    }

    fn catalog(package: String, version: Option<String>) -> Self {
        Self {
            id: package.clone(),
            title: package.clone(),
            source: Source::Catalog { package, version },
        }
    }

    fn installed_catalog(
        pin: &crate::catalog_generation::CatalogPin,
        installed: &InstalledPackages,
    ) -> Self {
        Self::catalog_with_installed_title(pin.name.clone(), pin.version.clone(), installed)
    }

    fn catalog_with_installed_title(
        package: String,
        version: String,
        installed: &InstalledPackages,
    ) -> Self {
        let material = installed.persona(&package);
        let mut persona = Self::catalog(package, Some(version));
        if let Some(material) = material {
            persona.title = material.display_title().to_owned();
        }
        persona
    }

    fn local(name: String, title: String, digest: String) -> Self {
        Self {
            id: name,
            title,
            source: Source::Local { digest },
        }
    }
}

#[derive(Serialize)]
struct Choice<'a> {
    #[serde(flatten)]
    persona: &'a Persona,
    description: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    current: Option<bool>,
    selectable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    selector: Option<crate::agent_hire::persona::Package>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<bool>,
    /// Whether a private persona's version is its newest. The list has every version kept.
    #[serde(skip_serializing_if = "Option::is_none")]
    latest: Option<bool>,
}

fn one_line(description: &str) -> String {
    description.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
#[test]
fn an_empty_install_set_has_no_selectable_personas() {
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    let scratch = ScratchDir::new("persona-choices");
    let store = open_migrated_for_tests(&dev_descriptor(
        "persona-choices",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let reply = choices(
        &store,
        &BlobCache::new(scratch.join("blobs")),
        &InstalledPackages::default(),
        json!({}),
    )
    .unwrap();
    assert_eq!(reply["choices"], json!([]));
}

fn is_head(agent: &AgentRow) -> bool {
    matches!(
        agent.role,
        AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
    )
}

fn active_revision(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<Option<(String, Option<CatalogRevisionPin>)>, ManagerOpError> {
    #[derive(Deserialize)]
    struct PinField {
        catalog_pin: Option<CatalogRevisionPin>,
    }

    let store_error = |_| ManagerOpError::store("the agent's persona record couldn't be read");
    let Some((role, payload)) = store
        .active_persona_metadata(&format!("agent:{agent_id}"))
        .map_err(store_error)?
    else {
        return Ok(None);
    };
    let payload: PinField = serde_json::from_str(&payload)
        .map_err(|_| ManagerOpError::store("the agent's persona record couldn't be read"))?;
    Ok(Some((role, payload.catalog_pin)))
}

fn legacy_current(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    installed: &InstalledPackages,
) -> Result<Option<Persona>, ManagerOpError> {
    Ok(match active_revision(store, &agent.agent_id)? {
        Some((_, Some(pin))) => Some(Persona::catalog_with_installed_title(
            pin.head.name,
            pin.head.version,
            installed,
        )),
        // A private persona has no catalog package, and neither has a legacy revision,
        // which still runs its stored built-in material.
        Some((role, None)) => Some(
            private_persona(store, &agent.agent_id)?.unwrap_or_else(|| Persona::builtin(&role)),
        ),
        None => private_persona(store, &agent.agent_id)?.or_else(|| {
            installed
                .persona_pin(head_persona_package(agent.persona_ref.as_deref()))
                .map(|pin| Persona::installed_catalog(pin, installed))
        }),
    })
}

pub fn choices(
    store: &AlfonsoCoreStore,
    cache: &BlobCache,
    installed: &InstalledPackages,
    params: Value,
) -> Result<Value, ManagerOpError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Request {
        agent_id: String,
    }

    let current = if params.is_null() || params.as_object().is_some_and(|fields| fields.is_empty())
    {
        None
    } else {
        let request: Request = serde_json::from_value(params)
            .map_err(|_| ManagerOpError::invalid("agentId must name an agent"))?;
        if request.agent_id.trim().is_empty() {
            return Err(ManagerOpError::invalid("agentId must name an agent"));
        }
        Some(configured_choice(store, installed, &request.agent_id)?)
    };
    let mut pins: Vec<_> = installed
        .pins()
        .filter(|pin| {
            pin.kind == PackageKind::Persona && pin.root && installed.persona(&pin.name).is_some()
        })
        .collect();
    pins.sort_by(|a, b| (&a.name, &a.version).cmp(&(&b.name, &b.version)));
    let catalog: Vec<_> = pins
        .into_iter()
        .map(|pin| {
            let description = cached_summary(pin, cache)
                .map(|summary| one_line(&summary))
                .filter(|summary| !summary.is_empty())
                .unwrap_or_else(|| "A persona from the CortexKit catalog.".into());
            (Persona::installed_catalog(pin, installed), description)
        })
        .collect();
    let selected = current.as_ref().map(|(persona, _, _)| persona);
    let mut choices: Vec<_> = catalog
        .iter()
        .map(|(persona, description)| Choice {
            persona,
            description,
            current: selected.map(|selected| persona == selected),
            selectable: true,
            selector: None,
            default: (persona.id == DEFAULT_HEAD_PERSONA).then_some(true),
            latest: None,
        })
        .collect();
    if let Some((persona, false, description)) = current
        .as_ref()
        .filter(|(persona, _, _)| !matches!(persona.source, Source::Local { .. }))
    {
        choices.push(Choice {
            persona,
            description,
            current: Some(true),
            selectable: false,
            selector: None,
            default: None,
            latest: None,
        });
    }
    let private = store.private_personas().map_err(|_| {
        ManagerOpError::store("Couldn't list this computer's private personas. Try again.")
    })?;
    let mut choices: Vec<Value> = choices.into_iter().map(|choice| json!(choice)).collect();
    for row in private {
        let Some(package) = row
            .bytes
            .checked_package()
            .filter(|package| !package.extends_retired_head())
        else {
            continue;
        };
        let selectable = crate::persona::private::verify_dependencies(&package, installed).is_ok();
        let selector = crate::agent_hire::persona::Package {
            package: package.name.clone(),
            version: Some(row.bytes.digest.clone()),
        };
        let summary = one_line(&package.summary);
        let persona = Persona::local(package.name, package.title, row.bytes.digest);
        choices.push(json!(Choice {
            current: selected.map(|selected| &persona == selected),
            persona: &persona,
            description: if summary.is_empty() {
                "Made on this computer."
            } else {
                &summary
            },
            selectable,
            selector: Some(selector),
            default: None,
            latest: Some(row.latest),
        }));
    }
    Ok(json!({"choices": choices}))
}

/// The private persona chosen for an agent.
fn private_persona(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<Option<Persona>, ManagerOpError> {
    let store_error = || ManagerOpError::store("the agent's persona record couldn't be read");
    let Some(local) = store
        .agent_local_persona(agent_id)
        .map_err(|_| store_error())?
    else {
        return Ok(None);
    };
    let package = local.checked_package().ok_or_else(store_error)?;
    Ok((!package.extends_retired_head())
        .then(|| Persona::local(package.name, package.title, local.digest)))
}

fn configured_choice(
    store: &AlfonsoCoreStore,
    installed: &InstalledPackages,
    agent_id: &str,
) -> Result<(Persona, bool, &'static str), ManagerOpError> {
    let store_error = |_| ManagerOpError::store("the agent's persona record couldn't be read");
    let agent = store
        .get_agent_row(agent_id)
        .map_err(|_| store_error(()))?
        .ok_or_else(|| ManagerOpError {
            code: "agent_not_found",
            message: "No agent has this id on this computer.".into(),
        })?;
    if !is_head(&agent) {
        return Err(ManagerOpError {
            code: "agent_not_head",
            message: "Only a Fonso head has a persona to choose.".into(),
        });
    }
    configured_choice_for_agent(store, installed, &agent)
}

fn configured_choice_for_agent(
    store: &AlfonsoCoreStore,
    installed: &InstalledPackages,
    agent: &AgentRow,
) -> Result<(Persona, bool, &'static str), ManagerOpError> {
    let agent_id = &agent.agent_id;
    let store_error = |_| ManagerOpError::store("the agent's persona record couldn't be read");
    if let Some(persona) = private_persona(store, agent_id)? {
        return Ok((persona, false, ""));
    }
    let hired = store
        .catalog_hire_persona(agent_id)
        .map_err(|_| store_error(()))?;
    let row = store
        .agent_configuration(agent_id)
        .map_err(|_| store_error(()))?;
    let id = head_persona_package(
        hired
            .as_deref()
            .or_else(|| {
                row.as_ref()
                    .filter(|row| !row.autonomy_only)
                    .map(|row| row.persona_id.as_str())
            })
            .or(agent.persona_ref.as_deref()),
    );
    if let Some(pin) = installed
        .persona_pin(id)
        .filter(|_| installed.persona(id).is_some())
    {
        return Ok((Persona::installed_catalog(pin, installed), true, ""));
    }
    // After a restart a version that never reached an applied plan can be unknown.
    let version = match installed.last_persona_version(id) {
        Some(version) => Some(version.to_owned()),
        None => active_revision(store, agent_id)?
            .and_then(|(_, pin)| pin.filter(|pin| pin.head.name == id))
            .map(|pin| pin.head.version),
    };
    Ok((
        Persona::catalog(id.into(), version),
        false,
        "This persona isn't installed on this computer yet.",
    ))
}
