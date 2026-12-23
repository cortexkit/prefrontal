//! Catalog role persona resolution and lifecycle.
//!
//! Internal agent prompts resolve as catalog roles over a 4-layer ladder
//! (embedded base, global, workspace, project) at dispatch time without active
//! revision pointers or flush calls.

pub mod attempted_resolution;
pub mod cache_identity;
pub mod capture;
pub mod check;
pub mod contract;
pub mod embedded_base;
pub mod good;
pub mod id;
pub mod inventory;
pub mod launch;
pub mod material;
pub mod pin;
pub mod resolve;
pub mod retention;
pub mod roots;
pub mod waiver;

pub use capture::{capture_role_sources, CapturedLayer, CapturedSourceSet};
pub use id::is_valid_role_id;
pub use material::RoleMaterial;
pub use resolve::{
    clear_served_dispatch_cache, compose_role, dispatch_unit_key, forget_served_dispatch_unit,
    get_served_dispatch_material, load_role, prepare_role_revision,
    record_served_dispatch_material, LoadedRole,
};
pub use roots::{
    derive_resolution_scope, resolve_role_layers, role_layer_logical_path, ResolvedRoleLayer,
    RoleLayerRoot, RoleResolutionError, RoleRootInputs, RoleTier, REJECTED_CHARACTER,
};

/// Construct typed fixed-prefix material only after the live role path has
/// resolved an id recorded in the executable inventory.
pub(in crate::persona) fn material_from_inventory(
    role_id: &str,
    source_revision_hash: &str,
    context_hash: &str,
    contract_hash: &str,
    material_hash: &str,
    bytes_utf8: &str,
) -> Option<RoleMaterial> {
    inventory::find(role_id).map(|row| {
        RoleMaterial::from_inventory_row(
            row,
            source_revision_hash,
            context_hash,
            contract_hash,
            material_hash,
            bytes_utf8,
        )
    })
}

/// Convert the authenticated `persona.material` result into the opaque type
/// required by a provider role send.
pub fn material_from_dispatch_response(
    role_id: &str,
    response: &serde_json::Value,
) -> Result<RoleMaterial, String> {
    if let Some(error) = response.get("error") {
        let code = error
            .get("code")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("persona_role_unresolved");
        let message = error
            .get("message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("role material resolution failed");
        return Err(format!("{code}: {message}"));
    }
    let string_field = |name: &str| {
        response
            .get(name)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| format!("persona.material response is missing `{name}`"))
    };
    let source_revision_hash = string_field("source_revision_hash")?;
    let context_hash = string_field("context_hash")?;
    let contract_hash = string_field("contract_hash")?;
    let material_hash = string_field("material_hash")?;
    let bytes_utf8 = string_field("bytes_utf8")?;
    material_from_inventory(
        role_id,
        source_revision_hash,
        context_hash,
        contract_hash,
        material_hash,
        bytes_utf8,
    )
    .ok_or_else(|| format!("catalog role `{role_id}` has no inventory row"))
}

#[cfg(any(test, feature = "test-support"))]
pub fn fixture_material(role_id: &str) -> RoleMaterial {
    let row = inventory::find(role_id).expect("test role has an inventory row");
    RoleMaterial::from_inventory_row(
        row,
        "fixture-source-revision",
        "fixture-context",
        "fixture-contract",
        "fixture-material",
        &inventory::render_fixture_row(row),
    )
}
