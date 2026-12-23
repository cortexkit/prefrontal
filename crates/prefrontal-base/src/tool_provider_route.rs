//! Role negotiation for routes that carry tool-provider operations.

use subc_client_rs::CallOptions;

/// A role-less route is discovery-only; calls and result/withdrawal operations
/// must negotiate tool-provider/v1 when the route is opened.
pub fn v1(mut options: CallOptions) -> CallOptions {
    options
        .role_versions
        .get_or_insert_with(Default::default)
        .insert(
            cortexkit_role_tool_provider::ROLE.to_owned(),
            cortexkit_role_tool_provider::VERSION.to_owned(),
        );
    options
}
