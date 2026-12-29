//! What a route to one runner session declares. The client library keeps a route
//! by these names, so every call about a session and the final close must use the
//! same ones: a close with other names would leave the route open.

use cortexkit_role_budget::SPEND_KEYS_EXHAUSTED_CONSUMER;
use std::time::Duration;
use subc_client_rs::{CallOptions, CloseRouteOptions};

/// Our reader of chat rows takes the speaker from a row's own `role`, in the words that
/// are the same for every program (`user`, `assistant`, `system`, `tool`). A runner sends
/// them only to a reader that says so, and the program's own words to all others.
const SESSION_NEUTRAL_ROLES: &str = "session-neutral-roles/v1";

pub(super) fn call_options(timeout: Duration) -> CallOptions {
    CallOptions {
        timeout,
        ..CallOptions::default()
    }
    .with_consumer_capability(SESSION_NEUTRAL_ROLES)
    .expect("a valid capability name")
    .with_consumer_capability(SPEND_KEYS_EXHAUSTED_CONSUMER)
    .expect("a valid capability name")
}

pub(super) fn close_options() -> CloseRouteOptions {
    CloseRouteOptions::default()
        .with_consumer_capability(SESSION_NEUTRAL_ROLES)
        .expect("a valid capability name")
        .with_consumer_capability(SPEND_KEYS_EXHAUSTED_CONSUMER)
        .expect("a valid capability name")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sessions_calls_and_its_close_name_the_same_route() {
        let call = call_options(Duration::from_secs(1)).consumer_capabilities();
        assert_eq!(
            call,
            ["session-neutral-roles/v1", "spend-keys-exhausted/v1"]
        );
        assert_eq!(close_options().consumer_capabilities(), call);
    }
}
