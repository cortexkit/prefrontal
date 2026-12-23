//! Context-extension validation hook for `contract` template references.
//!
//! Enforces:
//! - `persona-context/v2` admits `contract` ONLY for role-kind templates whose
//!   inventory row is `derived`.
//! - Agent personas, frozen-prose roles, and `CONTRACT_FROZEN`-waived roles cannot
//!   reference the derived contract string. The template validator separately admits
//!   only `contract.submit_tool` for Mason and Athena panel members' negotiated delivery flag.
//! - `persona-context/v1` never admits the derived contract string; the
//!   boolean flag is available in both supported context versions.

use crate::persona::context::v2::PERSONA_CONTEXT_V2;
use crate::persona::role::contract::{is_derived_role, is_frozen_prose_role};
use crate::persona::role::waiver::is_contract_frozen;
use crate::persona::wire::PersonaKind;

/// Returns true if a reference to `contract` is admitted for this bundle.
pub fn is_contract_reference_allowed(
    role: Option<&str>,
    kind: Option<PersonaKind>,
    context_version: &str,
) -> bool {
    if context_version != PERSONA_CONTEXT_V2 {
        return false;
    }
    match (kind, role) {
        (Some(PersonaKind::Role), Some(role_id)) => {
            if is_frozen_prose_role(role_id) || is_contract_frozen(role_id) {
                false
            } else {
                is_derived_role(role_id)
            }
        }
        _ => false,
    }
}

/// Returns true if `persona.check` must demand the presence of `{{ contract }}` for this bundle.
pub fn is_contract_presence_required(
    role: Option<&str>,
    kind: Option<PersonaKind>,
    context_version: &str,
) -> bool {
    is_contract_reference_allowed(role, kind, context_version)
}
