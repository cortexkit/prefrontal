//! What a daemon connection can do with a head scope's bind proof. Core only
//! stores and publishes the SHA-256 of a proof, never the proof itself.

pub use subc_protocol::error_codes::SCOPE_EPOCH_IN_USE as EPOCH_IN_USE;

pub use subc_protocol::manifest::{
    CAP_SCOPE_BIND_PROOF_V1, CAP_SCOPE_BIND_PROOF_V2, CAP_SCOPE_REPLACE_IF_IDLE_V1,
};

/// Read from each connection's HELLO_ACK, never inferred from a version or a
/// previous connection. Test callers can supply an explicit capability list.
#[derive(Debug, Default, Clone, Copy)]
pub struct Capabilities {
    pub bind_proof: bool,
    pub replace_if_idle: bool,
}

impl Capabilities {
    pub fn from_advertised(capabilities: &[String]) -> Self {
        Self {
            bind_proof: capabilities.iter().any(|c| c == CAP_SCOPE_BIND_PROOF_V2),
            replace_if_idle: capabilities
                .iter()
                .any(|c| c == CAP_SCOPE_REPLACE_IF_IDLE_V1),
        }
    }
}
