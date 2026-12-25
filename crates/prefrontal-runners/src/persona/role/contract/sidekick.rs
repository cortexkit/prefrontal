//! Contract derivation for the `sidekick.gather` role.

/// Derive the gather output contract from the strict model reply decoder.
pub fn derive_sidekick_gather_contract() -> String {
    crate::gather::reply::derive_gather_reply_contract("Sidekick Gather Reply")
}
