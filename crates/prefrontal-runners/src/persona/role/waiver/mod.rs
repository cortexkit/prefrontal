//! Shrink-only waiver registry for catalog roles.
//!
//! Two waiver kinds exist, both registered against migrated base layers:
//! - `TOOL_LITERAL`: bare tool names frozen by byte identity.
//! - `CONTRACT_FROZEN`: contract prose that derivation cannot reproduce byte-for-byte.
//!
//! Loadability is a loader-scope rule, never a waiver. Neither list may grow.

pub mod entries;
pub mod shrink_only;

pub use shrink_only::{
    refuse_loadability_waiver, validate_creation_baseline, validate_shrink_only,
    WaiverValidationError, PINNED_CONTRACT_FROZEN_BASELINE, PINNED_TOOL_LITERAL_BASELINE,
};

/// A bare tool literal waiver for a migrated base layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolLiteralWaiver {
    pub role_id: &'static str,
    pub allowed_tools: &'static [&'static str],
}

/// A frozen contract prose waiver with composed-scope effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractFrozenWaiver {
    pub role_id: &'static str,
    pub frozen_span: &'static str,
    pub content_slice: &'static str,
    pub pinned_contract_hash: &'static str,
}

/// Combined waiver entry for a single role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleWaiverEntry {
    pub role_id: &'static str,
    pub tool_literal: Option<ToolLiteralWaiver>,
    pub contract_frozen: Option<ContractFrozenWaiver>,
}

/// Look up a role's waiver entry from the per-role entry files.
pub fn find_waiver(role_id: &str) -> Option<RoleWaiverEntry> {
    entries::all_entries()
        .into_iter()
        .find(|entry| entry.role_id == role_id)
}

/// Returns true if the role has an active `CONTRACT_FROZEN` waiver.
pub fn is_contract_frozen(role_id: &str) -> bool {
    find_waiver(role_id).is_some_and(|entry| entry.contract_frozen.is_some())
}

/// Look up a role's `TOOL_LITERAL` waiver if present.
pub fn find_tool_literal_waiver(role_id: &str) -> Option<ToolLiteralWaiver> {
    find_waiver(role_id).and_then(|entry| entry.tool_literal)
}

/// Look up a role's `CONTRACT_FROZEN` waiver if present.
pub fn find_contract_frozen_waiver(role_id: &str) -> Option<ContractFrozenWaiver> {
    find_waiver(role_id).and_then(|entry| entry.contract_frozen)
}
