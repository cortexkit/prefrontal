use prefrontal_core_store::local_persona::{
    HireLocalPersonaRefusal, LocalPersona, LocalPersonaBytes,
};
use prefrontal_core_store::{
    AlfonsoCoreStore, ExpectedPersonaActive, PersonaActivationInput, PersonaPointerWrite,
    PersonaRevisionWrite,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use subc_protocol::ErrorBody;

use crate::catalog_install::InstalledPackages;
use crate::catalog_package_persona::local;
use crate::persona::catalog::loader::{BASE_HEAD_PERSONA, DEFAULT_HEAD_PERSONA};
use crate::persona::revision::PreparedSourceRevision;

pub use crate::catalog_package_persona::local::Compose;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Selection {
    Reference(String),
    Package(Package),
    Compose(Composition),
}

impl Default for Selection {
    fn default() -> Self {
        Self::Reference(DEFAULT_HEAD_PERSONA.into())
    }
}

pub fn selection_or_default<'de, D>(deserializer: D) -> Result<Selection, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<Selection>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Package {
    pub package: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Composition {
    pub compose: Compose,
}

pub enum Resolved {
    Catalog(Package),
    Local {
        version: LocalPersonaBytes,
        package: Box<LocalPersona>,
        compose: bool,
    },
}

impl Resolved {
    pub fn local_payload(&self) -> Result<Option<PreparedSourceRevision>, ErrorBody> {
        match self {
            Self::Local { package, .. } => local::revision(package).map(Some),
            Self::Catalog(_) => Ok(None),
        }
    }
}

fn refuse(code: &str, message: &str) -> ErrorBody {
    ErrorBody::new(code, message)
}

pub fn private_persona_missing(input: &Package) -> ErrorBody {
    refuse(
        "private_persona_missing",
        "That private persona isn't on this computer. Create it here, or copy it from the other computer, before hiring with it.",
    )
    .with_detail(match &input.version {
        Some(digest) => json!({"digest":digest}),
        None => json!({"package":input.package}),
    })
}

fn ambiguous(digests: Vec<String>) -> ErrorBody {
    refuse(
        "hire_local_persona_ambiguous",
        "Two or more private personas on this computer have that name. Choose one by its digest.",
    )
    .with_detail(json!({"digests":digests}))
}

fn message_tool_option() -> ErrorBody {
    refuse(
        "persona_message_tool_option",
        "A new option in a private persona can't set the message tool.",
    )
}

fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "could not resolve persona for hire");
    refuse(
        "store_error",
        "Couldn't read this computer's private personas. Try again.",
    )
}

pub fn resolve_private(
    store: &AlfonsoCoreStore,
    input: &Package,
) -> Result<(LocalPersonaBytes, LocalPersona), ErrorBody> {
    let missing = || private_persona_missing(input);
    let row = match &input.version {
        Some(digest) => store
            .private_persona(digest)
            .map_err(store_error)?
            .ok_or_else(missing)?,
        None => {
            let mut tips = store
                .private_persona_latest_versions(&input.package)
                .map_err(store_error)?;
            match tips.len() {
                0 => return Err(missing()),
                1 => tips.pop().unwrap(),
                _ => {
                    return Err(ambiguous(
                        tips.into_iter().map(|row| row.bytes.digest).collect(),
                    ))
                }
            }
        }
    };
    let version = row.bytes;
    let package = version
        .checked_package()
        .filter(|package| package.name == input.package && !package.extends_retired_head())
        .ok_or_else(missing)?;
    Ok((version, package))
}

fn resolve_compose(
    store: &AlfonsoCoreStore,
    input: &Compose,
    installed: &InstalledPackages,
) -> Result<(LocalPersonaBytes, LocalPersona), ErrorBody> {
    let assigns_message_tool = input.options.iter().any(|option| {
        option["values"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|value| !value["message_tool"].is_null())
    });
    let version = local::compose(input, installed).map_err(|error| {
        if assigns_message_tool {
            message_tool_option()
        } else {
            error
        }
    })?;
    let package = version
        .checked_package()
        .ok_or_else(|| store_error("invalid composed persona bytes"))?;
    if store
        .private_persona(&version.digest)
        .map_err(store_error)?
        .is_none()
    {
        if assigns_message_tool {
            return Err(message_tool_option());
        }
        let tips = store
            .private_persona_lineage_tips(&package.name)
            .map_err(store_error)?;
        if tips.len() > 1 {
            return Err(ambiguous(tips));
        }
    }
    Ok((version, package))
}

pub fn resolve(
    store: &AlfonsoCoreStore,
    selection: &Selection,
    expected: Option<&str>,
    installed: &InstalledPackages,
) -> Result<Resolved, ErrorBody> {
    let (version, package) = match selection {
        Selection::Reference(reference) => {
            let package = match reference.as_str() {
                "swe-head" | "alfonso" | "alfonso-say" => DEFAULT_HEAD_PERSONA,
                "base" => BASE_HEAD_PERSONA,
                name if name.starts_with('@') && name.contains('/') => name,
                _ => {
                    return Err(refuse(
                        "persona_not_head_persona",
                        "That isn't a persona name. Give an installed catalog persona's package name, such as @cortexkit/persona-swe-head, or leave persona out for the default.",
                    ))
                }
            };
            let pin = installed
                .persona_pin(package)
                .filter(|_| installed.persona(package).is_some())
                .ok_or_else(|| {
                    refuse(
                        "persona_not_ready",
                        "That persona isn't installed on this computer. Choose an installed persona, or propose {\"package\": \"<name>\"} so the hire card installs it.",
                    )
                })?;
            return Ok(Resolved::Catalog(Package {
                package: package.into(),
                version: Some(pin.version.clone()),
            }));
        }
        Selection::Compose(input) => resolve_compose(store, &input.compose, installed)?,
        Selection::Package(input) if !input.package.starts_with("local:") => {
            return Ok(Resolved::Catalog(input.clone()));
        }
        Selection::Package(input) => resolve_private(store, input)?,
    };
    if expected.is_some_and(|digest| digest != version.digest) {
        return Err(refuse(
            "hire_persona_changed",
            "The persona changed after the hire card was filed, so the hire stopped. Propose it again.",
        ));
    }
    local::revision(&package)?;
    Ok(Resolved::Local {
        version,
        package: Box::new(package),
        compose: matches!(selection, Selection::Compose(_)),
    })
}

pub(super) fn activate(
    store: &AlfonsoCoreStore,
    agent: &str,
    selection: &Resolved,
    operator: Option<&str>,
    now: i64,
) -> Result<(), ErrorBody> {
    let Resolved::Local {
        version,
        package,
        compose,
        ..
    } = selection
    else {
        return Ok(());
    };
    let revision = local::revision(package)?;
    let target = format!("agent:{agent}");
    let _commit = crate::catalog_package_persona::activation::commit_lock();
    let current = store
        .active_persona_revision(&target)
        .map_err(store_error)?;
    if current.as_deref() == Some(revision.source_revision_hash.as_str()) {
        if store
            .agent_local_persona(agent)
            .map_err(store_error)?
            .is_some_and(|pin| pin.digest == version.digest)
        {
            return Ok(());
        }
    }
    store
        .commit_hire_local_persona(
            &PersonaActivationInput {
                actor_subject: "operator".into(),
                actor_id: operator.unwrap_or(agent).into(),
                selector: target.clone(),
                reason: "approved on the hire card".into(),
                created_at: now,
                revisions: vec![PersonaRevisionWrite {
                    source_revision_hash: revision.source_revision_hash.clone(),
                    role: revision.payload.role.clone(),
                    payload_json: revision.payload.canonical_json(),
                    template_bundle_json: revision.template_bundle_json(),
                    created_at: now,
                }],
                renders: vec![],
                changes: vec![PersonaPointerWrite {
                    target: target.clone(),
                    role: revision.payload.role,
                    source_revision_hash: revision.source_revision_hash,
                }],
                expected_active: Some(vec![ExpectedPersonaActive {
                    target,
                    source_revision_hash: current,
                }]),
                fail_after_pointer_writes: None,
            },
            agent,
            version,
            *compose,
        )
        .map_err(store_error)?
        .map_err(|refusal| match refusal {
            HireLocalPersonaRefusal::Missing => private_persona_missing(&Package {
                package: package.name.clone(),
                version: Some(version.digest.clone()),
            }),
            HireLocalPersonaRefusal::Ambiguous(digests) => ambiguous(digests),
            HireLocalPersonaRefusal::MessageToolOption => message_tool_option(),
        })?;
    Ok(())
}
