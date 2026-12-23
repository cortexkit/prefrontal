//! Unlike room/session ids, agent ids are not hashed into subject tokens.
//! The `c_` durable prefix identifies an agent-owned delivery cursor (module-owned
//! cursors use `m_`). Keeping the registry id verbatim binds the existing agent cursor;
//! hashing that id would select a different consumer and abandon its delivery position.
pub use prefrontal_core_store::bus_outbox::subject_token;
pub fn validate_agent(id: &str) -> Result<(), String> {
    cortexkit_bus_naming::AccountNames::consumer_name(id)
        .map(|_| ())
        .map_err(|e| e.to_string())
}
#[cfg(test)]
mod tests {
    #[test]
    fn bus_invalid_agent_cannot_bind_a_durable() {
        assert!(super::validate_agent("agent_0123").is_ok());
        assert!(super::validate_agent("Agent_0123").is_err());
        assert!(super::validate_agent("agent.*").is_err());
    }
}
