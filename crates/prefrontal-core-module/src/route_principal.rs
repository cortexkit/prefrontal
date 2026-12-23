//! How a bind's daemon-attested principal reads to core.

/// Only the daemon-verified Callosum principal grants federated operator authority.
/// Harness and session labels describe the caller; they do not attest its identity.
pub(crate) fn bind_is_fed_operator(principal: Option<&subc_protocol::Principal>) -> bool {
    matches!(
        principal,
        Some(subc_protocol::Principal::Reserved { module_id }) if module_id == "callosum"
    )
}

/// Render the bind's attested principal the way operators and logs name it.
/// Only the `reserved:` form carries a colon, so no module id can render the
/// same label as `direct` or `unverified`.
pub(crate) fn route_principal_label(
    principal: Option<&subc_protocol::Principal>,
) -> Option<String> {
    principal.map(|principal| match principal {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        subc_protocol::Principal::Direct => "direct".to_string(),
        subc_protocol::Principal::Unverified => "unverified".to_string(),
    })
}
