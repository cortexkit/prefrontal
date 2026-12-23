//! Typed role material for the specification evidence-gather legs.

use prefrontal_core::campaign::CampaignStore;
use prefrontal_core::evidence::types::OMISSION_WHY_VARIANTS;

use prefrontal_base::persona::manifest::ToolCatalog;
use prefrontal_base::persona::role::RoleMaterial;
use prefrontal_base::persona::wire::{codes, WireError};
use prefrontal_base::provider::role_send::DynamicMessage;

// The role inventory records these paths as the spec.gather prompt builder and reply decoder.
const _: () = {
    let _ = spec_gather_role_leg;
    let _ = decode_spec_gather_evidence_ir;
};

/// Decode the Evidence IR reply against the gather decoder and its closed omission enum.
pub fn decode_spec_gather_evidence_ir(
    text: &str,
) -> Result<
    crate::gather_evidence::final_output::GatherFinalOutput,
    prefrontal_base::gather::reply::GatherReplyRefusal,
> {
    debug_assert!(!OMISSION_WHY_VARIANTS.is_empty());
    crate::gather_evidence::final_output::parse_gather_final_output(text)
}

/// The slot the `spec.gather` role base leaves in its pinned text for the
/// evidence-package limit. The limit follows the seated models' context windows
/// and can differ between the first gather and a later re-gather of the same
/// campaign, so it is filled when each gather is sent rather than when the
/// campaign pins its role text.
pub const SPEC_GATHER_PACKAGE_LIMIT_SLOT: &str = "{{ package_limit }}";

/// The system prompt one spec gather is sent with: the campaign-pinned text
/// with its package-limit slot filled from `max_package_tokens`, the ceiling
/// the module enforces on this gather. An authored override without the slot
/// is sent as written.
pub fn spec_gather_system_prompt(
    material: &RoleMaterial,
    max_package_tokens: Option<usize>,
) -> String {
    material.fixed_prefix().replace(
        SPEC_GATHER_PACKAGE_LIMIT_SLOT,
        &crate::gather_prompt::package_limit_sentence(max_package_tokens),
    )
}

/// Resolve the campaign-pinned prefix and pair it with one gather request message.
pub fn spec_gather_role_leg(
    store: &dyn CampaignStore,
    campaign_id: &str,
    message: String,
    tool_catalog: &ToolCatalog,
) -> Result<(RoleMaterial, DynamicMessage), WireError> {
    let pinned = crate::campaign::role_pin_map::resume_campaign_pin(
        store,
        campaign_id,
        "spec.gather",
        tool_catalog,
    )?
    .ok_or_else(|| {
        WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            format!("spec campaign `{campaign_id}` has no pinned `spec.gather` material"),
        )
    })?;
    let material = pinned.to_role_material().ok_or_else(|| {
        WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            "spec campaign role `spec.gather` is absent from the role inventory",
        )
    })?;
    Ok((material, DynamicMessage::new(message)))
}
