//! Waiver entry for `spec.aggregator`.

use crate::persona::role::waiver::{ContractFrozenWaiver, RoleWaiverEntry, ToolLiteralWaiver};

/// `emit_section` is attached to every aggregator send. Waiver matching
/// canonicalizes AFT-prefixed tool names to their bare form.
pub static ALLOWED_TOOLS: &[&str] = &["emit_section"];

pub fn entry() -> RoleWaiverEntry {
    RoleWaiverEntry {
        role_id: "spec.aggregator",
        tool_literal: Some(ToolLiteralWaiver {
            role_id: "spec.aggregator",
            allowed_tools: ALLOWED_TOOLS,
        }),
        contract_frozen: Some(ContractFrozenWaiver {
            role_id: "spec.aggregator",
            frozen_span: "Section bodies leave your hands only through the emit_section tool, which the module provides: call it once per selected section with the complete replacement body. Only after every emitted section is in, finish with one submit_result call",
            content_slice: "spec.aggregator contract prose rewrite",
            pinned_contract_hash:
                "15c79e4cc60c29c6763858e89df3725218044c251f51c39de2e44aff6b620279",
        }),
    }
}
