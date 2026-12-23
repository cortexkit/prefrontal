//! Resume-time contract rebinding for persisted campaign role material.
//!
//! A decoder contract change does not invalidate authored source. When a pin
//! retains its immutable source capture and frozen context, resume renders that
//! same source with the current derived contract and code-owned section before
//! the campaign store atomically publishes the new binding. The stale-contract
//! refusal is reserved for legacy or damaged pins that cannot be re-rendered.

use serde::Deserialize;
use serde_json::{json, Value};

use crate::persona::context::{ContextTargetKind, PersonaContext};
use crate::persona::manifest::ToolCatalog;
use crate::persona::role::contract::sections::ContractSection;
use crate::persona::role::contract::{contract_hash, derive_contract, is_frozen_prose_role};
use crate::persona::role::good::ComposedSourceSnapshot;
use crate::persona::role::{compose_role, prepare_role_revision, RoleRootInputs};
use crate::persona::wire::codes;
use crate::persona::wire::WireError;

use super::material::PinnedRoleMaterial;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinResumeOutcome {
    pub resumed: bool,
    pub role_id: String,
    pub pinned_contract_hash: String,
    pub current_contract_hash: String,
    pub contract_stale: bool,
}

/// Compare the decoder contract and, when retained, the section template hash.
pub fn validate_pin_resume(pinned: &PinnedRoleMaterial) -> Result<PinResumeOutcome, WireError> {
    let mut outcome = validate_pin_resume_for_role(&pinned.role_id, &pinned.contract_hash)?;
    if let Some(pinned_section_hash) = pinned_section_source_hash(pinned) {
        let current_section_hash =
            ContractSection::for_role(&pinned.role_id).map(ContractSection::source_hash);
        outcome.contract_stale |= current_section_hash.as_deref() != Some(&pinned_section_hash);
        outcome.resumed = !outcome.contract_stale;
    }
    Ok(outcome)
}

fn pinned_section_source_hash(pinned: &PinnedRoleMaterial) -> Option<String> {
    // Read only the binding, not all the source bytes. Admission still validates
    // the full capture and handles missing, corrupt, or mismatched sources.
    #[derive(Deserialize)]
    struct SectionBinding {
        role: String,
        #[serde(default)]
        section_source_hash: Option<String>,
    }

    let binding: SectionBinding =
        serde_json::from_str(pinned.source_capture_json.as_deref()?).ok()?;
    if binding.role != pinned.role_id {
        return None;
    }
    binding.section_source_hash
}

/// Report whether resume needs contract re-resolution. A moved hash is not by
/// itself a refusal because the retained source and context can be re-rendered.
pub fn validate_pin_resume_for_role(
    role_id: &str,
    pinned_contract_hash: &str,
) -> Result<PinResumeOutcome, WireError> {
    if is_frozen_prose_role(role_id) {
        return Ok(PinResumeOutcome {
            resumed: true,
            role_id: role_id.to_string(),
            pinned_contract_hash: pinned_contract_hash.to_string(),
            current_contract_hash: String::new(),
            contract_stale: false,
        });
    }

    let current_contract_hash = contract_hash(role_id);
    Ok(PinResumeOutcome {
        resumed: pinned_contract_hash == current_contract_hash,
        role_id: role_id.to_string(),
        pinned_contract_hash: pinned_contract_hash.to_string(),
        contract_stale: pinned_contract_hash != current_contract_hash,
        current_contract_hash,
    })
}

/// Re-render one stale pin from its retained immutable source and frozen context.
pub fn reresolve_pin_contract(
    pinned: &PinnedRoleMaterial,
    context_version: &str,
    context_json: &str,
    source_capture_json: &str,
    tool_catalog: &ToolCatalog,
) -> Result<PinnedRoleMaterial, WireError> {
    let context_value: Value = serde_json::from_str(context_json)
        .map_err(|error| stale_contract_error(pinned, Some(error.to_string())))?;
    let context = PersonaContext::parse(&context_value, ContextTargetKind::Role)
        .map_err(|error| stale_contract_error(pinned, Some(error.message)))?;
    if context.context_hash() != pinned.context_hash {
        return Err(stale_contract_error(
            pinned,
            Some("retained context no longer matches its pinned hash".to_string()),
        ));
    }

    let snapshot = ComposedSourceSnapshot::from_json(source_capture_json)
        .map_err(|error| stale_contract_error(pinned, Some(error.to_string())))?;
    if snapshot.role != pinned.role_id {
        return Err(stale_contract_error(
            pinned,
            Some("retained source capture names a different role".to_string()),
        ));
    }
    let mut loaded = compose_role(snapshot.to_captured_source_set(), Some(tool_catalog))
        .map_err(|failure| stale_contract_error(pinned, Some(failure.message)))?;
    crate::persona::role::check::validate_captured_role(
        &mut loaded,
        context_version,
        Some(tool_catalog),
    )
    .map_err(|failure| stale_contract_error(pinned, Some(failure.message)))?;

    let mut inputs = RoleRootInputs::from_environment(None);
    inputs.workspace_id = context.agent.workspace.clone();
    let prepared = prepare_role_revision(&inputs, &loaded)
        .map_err(|error| stale_contract_error(pinned, Some(error.to_string())))?;
    if prepared.source_revision_hash != pinned.source_revision_hash {
        return Err(stale_contract_error(
            pinned,
            Some("retained source no longer matches its pinned revision hash".to_string()),
        ));
    }

    let derived = derive_contract(&pinned.role_id);
    let current_contract_hash = derived
        .as_ref()
        .map(|contract| contract.contract_hash.clone())
        .unwrap_or_default();
    let contract_text = derived.as_ref().map(|contract| contract.rendered.as_str());
    let render_context = crate::persona::context::v2::inject_contract(&context, contract_text);
    let bytes_utf8 = loaded
        .render_material(&render_context)
        .map_err(|failure| stale_contract_error(pinned, Some(failure.message)))?;
    if let Some(contract_text) = contract_text.filter(|_| {
        context_version == crate::persona::context::v2::PERSONA_CONTEXT_V2
            && !is_frozen_prose_role(&pinned.role_id)
            && crate::persona::role::waiver::find_contract_frozen_waiver(&pinned.role_id).is_none()
    }) {
        crate::persona::role::contract::verifier::verify_verbatim_contiguous_delivery(
            &bytes_utf8,
            contract_text,
        )
        .map_err(|error| stale_contract_error(pinned, Some(error.to_string())))?;
    }

    let mut rebound = PinnedRoleMaterial::new(
        &pinned.role_id,
        &pinned.source_revision_hash,
        &pinned.top_tier,
        &pinned.context_hash,
        current_contract_hash,
        crate::persona::revision::sha256_hex_bytes(bytes_utf8.as_bytes()),
        bytes_utf8,
        pinned.pinned_at,
    );
    let mut capture_json = source_capture_json.to_string();
    if let Some(previous_hash) = snapshot.section_source_hash {
        let current_hash = loaded
            .contract_section()
            .ok_or_else(|| stale_contract_error(pinned, None))?
            .source_hash();
        if previous_hash != current_hash {
            // Replace only the section binding; other capture metadata can be
            // owned by the caller and need not be known to the role renderer.
            let mut capture: Value = serde_json::from_str(source_capture_json)
                .map_err(|error| stale_contract_error(pinned, Some(error.to_string())))?;
            capture["section_source_hash"] = Value::String(current_hash);
            capture_json = capture.to_string();
        }
    }
    rebound.source_capture_json = Some(capture_json);
    Ok(rebound)
}

pub fn stale_contract_error(
    pinned: &PinnedRoleMaterial,
    rerender_failure: Option<String>,
) -> WireError {
    let mut details = json!({
        "role_id": pinned.role_id,
        "pinned_contract_hash": pinned.contract_hash,
        "current_contract_hash": contract_hash(&pinned.role_id),
    });
    if let Some(hash) = pinned_section_source_hash(pinned) {
        details["pinned_section_source_hash"] = json!(hash);
        details["current_section_source_hash"] =
            json!(ContractSection::for_role(&pinned.role_id).map(ContractSection::source_hash));
    }
    if let Some(failure) = rerender_failure {
        details["rerender_failure"] = Value::String(failure);
    }
    WireError::new(
        codes::PERSONA_ROLE_PIN_CONTRACT_STALE,
        format!(
            "pinned contract for role `{}` is stale and its retained source or context could not be re-rendered",
            pinned.role_id
        ),
    )
    .with_details(details)
}
