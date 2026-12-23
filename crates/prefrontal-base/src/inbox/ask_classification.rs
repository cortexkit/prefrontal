use prefrontal_core::ask::types::AskRequest;

/// Consult-owned asks are consumed by a durable consult drive, not a host-session child.
pub fn is_consult_owned_clarification_ask(ask: &AskRequest) -> bool {
    ask.owner_instance_id.as_deref() == Some("broca")
}
