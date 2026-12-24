/// A typed request-shape refusal cannot be fixed by sending the same request to
/// another route. Match the error code, not words in the provider's diagnostic.
pub fn oneshot_request_invalid(error: &str) -> bool {
    error.starts_with("request_invalid:")
}

/// Mark a reply rejected by a decoder or validator with its own error code.
/// Unlike transport errors, these failures do not count against route availability.
pub fn oneshot_contract_error(error: impl std::fmt::Display) -> String {
    format!("reply_contract_error: {error}")
}

/// What a failed `llm.oneshot` attempt, rendered as `code: message`, tells routing
/// about the route it ran on. Account or request-shape refusals,
/// and Broca owner mismatches are not evidence against the provider route; the error still
/// reaches the caller, but it must not trigger route-failure retry or cooldown.
pub fn is_runner_resource_limit(error: &str) -> bool {
    [
        "context_ceiling",
        "budget_exhausted",
        "context_ceiling_wait",
    ]
    .iter()
    .any(|code| {
        error.starts_with(&format!("{code}:")) || error.contains(&format!("handler error {code}:"))
    })
}

pub fn oneshot_failure_route_outcome(error: &str) -> crate::routing_wire::RouteOutcome {
    if error.starts_with("reply_contract_error:") || error.starts_with("empty_reply:") {
        crate::routing_wire::RouteOutcome::ContractError
    } else if is_runner_resource_limit(error)
        || oneshot_request_invalid(error)
        || error.starts_with("scope_owner_mismatch:")
        || crate::routing_wait::account_refusal_text(error)
    {
        crate::routing_wire::RouteOutcome::Interrupted
    } else {
        crate::routing_wire::RouteOutcome::Error
    }
}
