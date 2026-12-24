//! Waiver entry for `spec.gather`.

use crate::persona::role::waiver::{RoleWaiverEntry, ToolLiteralWaiver};

pub static ALLOWED_TOOLS: &[&str] = &[
    "read",
    "glob",
    "grep",
    "search",
    "outline",
    "zoom",
    "callgraph",
];

pub fn entry() -> RoleWaiverEntry {
    RoleWaiverEntry {
        role_id: "spec.gather",
        tool_literal: Some(ToolLiteralWaiver {
            role_id: "spec.gather",
            allowed_tools: ALLOWED_TOOLS,
        }),
        contract_frozen: None,
    }
}
