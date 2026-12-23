//! Frozen bare-tool references preserved by the mason byte-identity fixture.

use crate::persona::role::waiver::{RoleWaiverEntry, ToolLiteralWaiver};

pub static ALLOWED_TOOLS: &[&str] = &["ask", "notify", "knowhow", "sidekick", "work"];

pub fn entry() -> RoleWaiverEntry {
    RoleWaiverEntry {
        role_id: "mason",
        tool_literal: Some(ToolLiteralWaiver {
            role_id: "mason",
            allowed_tools: ALLOWED_TOOLS,
        }),
        contract_frozen: None,
    }
}
