use prefrontal_core_store::{
    local_persona::LocalPersona,
    quick_sessions::{private_slot, StoredSession},
    AlfonsoCoreStore,
};
use serde_json::json;
use subc_protocol::ErrorBody;

use crate::{
    catalog_consumer::CatalogConsumer,
    catalog_install::{revision_capabilities, InstalledPackages},
    catalog_package_persona::activation,
    fetch_plan::head_tool_groups::{extends_builtin, is_prefrontal_tag},
};

use super::{
    manifest::{CapabilityDelivery, PersonaNeed},
    private, PreparedSourceRevision, SourceRevisionPayload,
};

pub fn head_chain(revision: &SourceRevisionPayload, local: Option<&LocalPersona>) -> bool {
    let is_persona_base = |name| name == "@cortexkit/persona-base";
    let builtin = match local {
        Some(package) => extends_builtin(package.body["extends"].as_str()),
        None => revision
            .catalog_pin
            .as_ref()
            .is_some_and(|pin| pin.builtin.is_some()),
    };
    builtin
        || revision.catalog_pin.as_ref().is_some_and(|pin| {
            std::iter::once(&pin.head)
                .chain(&pin.chain)
                .any(|layer| is_persona_base(layer.name.as_str()))
        })
        || revision
            .layers
            .iter()
            .any(|layer| is_persona_base(layer.logical_path.as_str()))
}

pub fn check_slot(
    revision: &SourceRevisionPayload,
    local: Option<&LocalPersona>,
    installed: &InstalledPackages,
) -> Result<(), ErrorBody> {
    let reject_head = || {
        ErrorBody::new(
            "not_a_session_persona",
            "That persona is for Fonsos, not quick sessions. Pick a quick-session persona.",
        )
    };
    if head_chain(revision, local) {
        return Err(reject_head());
    }
    let capabilities = revision_capabilities(revision).map_err(store_unavailable)?;
    if capabilities
        .iter()
        .any(|item| item.need != PersonaNeed::Optional && is_prefrontal_tag(&item.capability))
    {
        return Err(reject_head());
    }
    if let Some(item) = capabilities.iter().find(|item| {
        item.need != PersonaNeed::Optional && item.default_delivery != CapabilityDelivery::Direct
    }) {
        return Err(ErrorBody::new(
            "session_delivery_unsupported",
            "Quick sessions give every tool directly, but this persona sets a tool to Pinned or Search. Pick another persona.",
        ).with_detail(json!({"capability":item.capability})));
    }
    if let Some(package) = local {
        private::verify_dependencies(package, installed)?;
    }
    Ok(())
}

pub fn checked_private_revision(
    package: &LocalPersona,
    installed: &InstalledPackages,
) -> Result<PreparedSourceRevision, ErrorBody> {
    let revision = private::revision(package)?;
    check_slot(&revision.payload, Some(package), installed)?;
    Ok(revision)
}

pub fn private_slot_missing(name: &str, digest: Option<&str>) -> ErrorBody {
    ErrorBody::new(
        "private_persona_missing",
        "That version of the private persona isn't on this computer.",
    )
    .with_detail(digest.map_or_else(
        || json!({"package":name}),
        |digest| json!({"digest":digest}),
    ))
}

fn store_unavailable(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "quick session could not bind its persona");
    ErrorBody::new(
        "session_store_unavailable",
        "This quick-session request couldn't be finished. Try again.",
    )
}

/// The session reference the runner of `row` puts on its run events.
pub fn runner_ref(row: &StoredSession) -> String {
    crate::session_ref::hosted(&row.runner, &row.harness, &row.session)
}

pub fn reserve(
    catalog: Option<&CatalogConsumer>,
    store: &AlfonsoCoreStore,
    row: &mut StoredSession,
) -> Result<(), ErrorBody> {
    // Reserve the frozen material before catalog reclamation can remove its blobs.
    let _commit = activation::commit_lock();
    let installed = catalog
        .map(CatalogConsumer::installed_packages)
        .unwrap_or_default();
    let revision = if let Some((name, digest)) = private_slot(&row.persona) {
        let missing = || private_slot_missing(name, digest);
        let digest = digest.ok_or_else(missing)?;
        let private = store
            .private_persona(digest)
            .map_err(store_unavailable)?
            .filter(|private| private.name == name)
            .ok_or_else(missing)?;
        let package = private
            .bytes
            .checked_package()
            .ok_or_else(|| store_unavailable("invalid private persona bytes"))?;
        let revision = checked_private_revision(&package, &installed)?;
        row.persona_version = digest.into();
        row.persona_incarnation = digest.into();
        revision
    } else {
        let absent = || {
            ErrorBody::new(
            "persona_not_installed",
            "That persona isn't installed on this computer. Install it from the Catalog, or pick another.",
        )
        };
        let pin = installed.persona_pin(&row.persona).ok_or_else(absent)?;
        let persona = installed.persona(&row.persona).ok_or_else(absent)?;
        check_slot(&persona.revision().payload, None, &installed)?;
        row.persona_version = pin.version.clone();
        row.persona_incarnation = pin.incarnation.clone().ok_or_else(absent)?;
        persona.revision().clone()
    };
    row.persona_revision_json = revision.payload.canonical_json();
    row.persona_templates_json = revision.template_bundle_json();
    if !store
        .reserve_quick_session(row, &runner_ref(row))
        .map_err(|error| {
            if error.refusal() == Some(prefrontal_core_store::StoreRefusal::ProjectFolderChanging) {
                let mut refusal = ErrorBody::new(
                    "project_folder_changing",
                    prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT,
                );
                refusal.detail = Some(serde_json::json!({"group":"wait","retryable":true}));
                refusal
            } else {
                store_unavailable(error)
            }
        })?
    {
        return Err(store_unavailable("quick session identity already reserved"));
    }
    Ok(())
}
