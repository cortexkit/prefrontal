use prefrontal_core_store::{local_persona::is_retired_head_role, AlfonsoCoreStore};

use crate::persona::revision::{SourceLayerKind, SourceRevisionPayload};
use crate::persona::wire::WireError;

pub(super) fn retired_direct(role: &str, payload: &SourceRevisionPayload) -> bool {
    is_retired_head_role(role) && payload.catalog_pin.is_none() && !has_package_layer(payload)
}

pub(super) fn has_package_layer(payload: &SourceRevisionPayload) -> bool {
    payload.layers.iter().any(|layer| {
        matches!(
            layer.source_kind,
            Some(SourceLayerKind::Catalog | SourceLayerKind::LocalPackage)
        )
    })
}

pub fn check_local_persona_available(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<(), WireError> {
    if let Some(bytes) = store
        .agent_local_persona(agent)
        .map_err(|error| WireError::new("persona_unavailable", error.to_string()))?
    {
        if !bytes
            .checked_package()
            .is_some_and(|p| !p.extends_retired_head())
        {
            return Err(WireError::new(
                "persona_unavailable",
                "This Alfonso's local persona extends a built-in persona that no longer exists, and its saved copy can't be read. Compose the persona again on an installed catalog persona.",
            ));
        }
    }
    Ok(())
}

pub fn head_has_retired_direct_revision(
    store: &AlfonsoCoreStore,
    agent: &str,
) -> Result<bool, WireError> {
    let active = store
        .active_retired_head_payload(&format!("agent:{agent}"))
        .map_err(super::ledger_error)?;
    let Some(payload) = active else {
        return Ok(false);
    };
    let payload: SourceRevisionPayload = serde_json::from_str(&payload)
        .map_err(|error| WireError::new("persona_unavailable", error.to_string()))?;
    Ok(retired_direct(&payload.role, &payload))
}
