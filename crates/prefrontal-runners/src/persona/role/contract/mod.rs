//! Output contract derivation for catalog roles.
//!
//! For every inventory row whose contract column reads `derived`, `contract` is
//! rendered from the decoder's own types and constants. Hand-typed copies of legacy
//! schema prose are avoided by deriving directly from compiled symbols and enums.

pub mod catalog;
pub mod consult;
pub mod sections;
pub mod sidekick;
pub mod spec;
pub mod verifier;
pub mod workers;

use prefrontal_core::rfc8785::sha256_hex_utf8;
pub use verifier::{verify_verbatim_contiguous_delivery, VerbatimDeliveryError};

/// Non-generated role IDs with derived contracts. Lane roles expand from their enum.
pub const ALL_DERIVED_ROLES: &[&str] = &[
    "spec.gather",
    "spec.member",
    "spec.aggregator",
    "athena.panel_member",
    "athena.synthesizer",
    "sidekick.gather",
    "wake.author",
];

/// All role IDs with frozen prose contracts (no derived contract; contract hash is "").
pub const ALL_FROZEN_PROSE_ROLES: &[&str] = &[
    "mason",
    "sidekick.reader",
    "sidekick.reviewer",
    "sidekick.map",
    "sidekick.explore",
];

/// A derived output contract and its SHA-256 hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivedContract {
    pub role_id: String,
    pub rendered: String,
    pub contract_hash: String,
}

impl DerivedContract {
    pub fn new(role_id: impl Into<String>, rendered: impl Into<String>) -> Self {
        let role_id = role_id.into();
        let rendered = rendered.into();
        let contract_hash = sha256_hex_utf8(&rendered);
        Self {
            role_id,
            rendered,
            contract_hash,
        }
    }
}

/// Returns true if the given role ID corresponds to a derived contract row.
pub fn is_derived_role(role_id: &str) -> bool {
    ALL_DERIVED_ROLES.contains(&role_id)
}

/// Returns true if the given role ID corresponds to a frozen prose row.
pub fn is_frozen_prose_role(role_id: &str) -> bool {
    ALL_FROZEN_PROSE_ROLES.contains(&role_id)
}

/// Derive the contract for a given role ID. Returns `None` for frozen-prose or unknown roles.
pub fn derive_contract(role_id: &str) -> Option<DerivedContract> {
    let rendered = match role_id {
        "spec.gather" => spec::derive_spec_gather_contract(),
        "spec.member" => spec::derive_spec_member_contract(),
        "spec.aggregator" => spec::derive_spec_aggregator_contract(),
        "athena.panel_member" => consult::derive_athena_panel_member_contract(),
        "athena.synthesizer" => consult::derive_athena_synthesizer_contract(),
        "sidekick.gather" => sidekick::derive_sidekick_gather_contract(),
        "wake.author" => sidekick::derive_wake_author_contract(),
        _ => return None,
    };

    Some(DerivedContract::new(role_id, rendered))
}

/// Compute the contract hash for a role ID.
///
/// Returns the SHA-256 hash of the derived contract for derived roles.
/// Returns `""` permanently for frozen-prose roles.
pub fn contract_hash(role_id: &str) -> String {
    if is_frozen_prose_role(role_id) {
        String::new()
    } else if let Some(derived) = derive_contract(role_id) {
        derived.contract_hash
    } else {
        String::new()
    }
}
