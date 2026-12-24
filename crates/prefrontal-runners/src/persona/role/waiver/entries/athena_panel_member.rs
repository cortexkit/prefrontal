use crate::persona::role::waiver::{RoleWaiverEntry, ToolLiteralWaiver};

pub fn entry() -> RoleWaiverEntry {
    RoleWaiverEntry {
        role_id: "athena.panel_member",
        tool_literal: Some(ToolLiteralWaiver {
            role_id: "athena.panel_member",
            allowed_tools: &["read", "search", "outline", "zoom", "callgraph"],
        }),
        contract_frozen: None,
    }
}
