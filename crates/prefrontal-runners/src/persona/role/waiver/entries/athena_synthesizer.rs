use crate::persona::role::waiver::RoleWaiverEntry;

pub fn entry() -> RoleWaiverEntry {
    RoleWaiverEntry {
        role_id: "athena.synthesizer",
        tool_literal: None,
        contract_frozen: None,
    }
}
