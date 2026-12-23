use crate::persona::role::waiver::RoleWaiverEntry;

pub fn entry() -> RoleWaiverEntry {
    RoleWaiverEntry {
        role_id: "wake.author",
        tool_literal: None,
        contract_frozen: None,
    }
}
