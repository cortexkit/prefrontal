//! Typed role material for specification campaign member and aggregator legs.

use prefrontal_core::campaign::CampaignStore;

use prefrontal_base::persona::manifest::ToolCatalog;
use prefrontal_base::persona::role::RoleMaterial;
use prefrontal_base::persona::wire::{codes, WireError};
use prefrontal_base::provider::role_send::DynamicMessage;

fn campaign_role_leg(
    store: &dyn CampaignStore,
    campaign_id: &str,
    role_id: &'static str,
    message: String,
    tool_catalog: &ToolCatalog,
) -> Result<(RoleMaterial, DynamicMessage), WireError> {
    let pinned = crate::campaign::role_pin_map::resume_campaign_pin(
        store,
        campaign_id,
        role_id,
        tool_catalog,
    )?
    .ok_or_else(|| {
        WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            format!("spec campaign `{campaign_id}` has no pinned `{role_id}` material"),
        )
    })?;
    let material = pinned.to_role_material().ok_or_else(|| {
        WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            format!("spec campaign role `{role_id}` is absent from the role inventory"),
        )
    })?;
    Ok((material, DynamicMessage::new(message)))
}

// Renaming either function must also update the canonical producer path in the role inventory.
const _: () = {
    let _ = spec_member_role_leg;
    let _ = spec_aggregator_role_leg;
};

/// Resolve the campaign-pinned prefix and pair it with one member round message.
pub fn spec_member_role_leg(
    store: &dyn CampaignStore,
    campaign_id: &str,
    message: String,
    tool_catalog: &ToolCatalog,
) -> Result<(RoleMaterial, DynamicMessage), WireError> {
    campaign_role_leg(store, campaign_id, "spec.member", message, tool_catalog)
}

pub(crate) fn spec_member_round_message(mut message: String, submit_tool: bool) -> String {
    message.push_str(
        prefrontal_base::persona::role::contract::spec::spec_member_recording_instruction(
            submit_tool,
        ),
    );
    message
}

/// Resolve the campaign-pinned prefix and pair it with one aggregator round or retry message.
pub fn spec_aggregator_role_leg(
    store: &dyn CampaignStore,
    campaign_id: &str,
    message: String,
    tool_catalog: &ToolCatalog,
) -> Result<(RoleMaterial, DynamicMessage), WireError> {
    campaign_role_leg(store, campaign_id, "spec.aggregator", message, tool_catalog)
}

#[cfg(any(test, feature = "test-support"))]
pub fn embedded_role_prefix(role_id: &str) -> String {
    let source = prefrontal_base::persona::role::embedded_base::find(role_id)
        .unwrap_or_else(|| panic!("missing embedded role `{role_id}`"));
    prefrontal_base::persona::manifest::split_frontmatter(source)
        .unwrap_or_else(|error| panic!("embedded role `{role_id}` is invalid: {}", error.message))
        .1
}
