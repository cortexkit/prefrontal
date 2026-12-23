use super::*;
use prefrontal_core::attestation::VerifiedWords;

pub(super) async fn resolve(
    state: &CoreState,
    route: &RouteContext,
    sender_session: &str,
    value: Option<&Value>,
    call_key: Option<&str>,
) -> Result<Vec<VerifiedWords>, subc_protocol::ErrorBody> {
    if value.is_some() {
        let scoped_probe =
            prefrontal_core_module::scenario::scope_is_probe(&state.store, route.scope.as_ref())?;
        let agent = state
            .store
            .resolve_live_agent_id_by_session_id(sender_session)
            .map_err(|_| {
                prefrontal_core_module::attestation::refusal("attest_store_unavailable")
            })?;
        let session_probe = match agent {
            prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => {
                state.store.runner_head_is_probe(&agent).map_err(|_| {
                    prefrontal_core_module::attestation::refusal("attest_store_unavailable")
                })?
            }
            _ => false,
        };
        if scoped_probe || session_probe {
            return Err(prefrontal_core_module::attestation::refusal(
                "attest_probe_refused",
            ));
        }
    }
    let refs = prefrontal_core_module::attestation::references(value)?;
    if refs.is_empty() {
        return Ok(Vec::new());
    }
    // Tool dispatch has already authenticated the runner and re-pointed its
    // route at the head's residence, replacing RouteContext.carrier with core's
    // reserved principal rather than the runner's original principal.
    // Resolve the runner from the trusted head scope, not the transport identity.
    let binding = match route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Head)
        .and_then(|stamp| stamp.attributes.agent_id.as_deref())
    {
        Some(agent_id) => state
            .store
            .runner_head_binding(agent_id)
            .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))?,
        None => None,
    };
    if let Some(binding) = binding {
        if binding.native_session != route.session || binding.harness != route.harness {
            return Err(prefrontal_core_module::attestation::refusal(
                "attest_sender_route_mismatch",
            ));
        }
        return state
            .manager
            .resolve_head_attestations(&binding, &refs, call_key)
            .await;
    }
    let agent = match state
        .store
        .resolve_live_agent_id_by_session_id(sender_session)
    {
        Ok(prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent)) => Some(agent),
        _ => None,
    };
    prefrontal_core_module::attestation::resolve(
        state.store.as_ref(),
        sender_session,
        agent.as_deref(),
        &refs,
        call_key,
        None,
    )
    .await
}

pub(super) fn send_references<'a>(method: &str, params: &'a Value) -> Option<&'a Value> {
    match method {
        "peer.enqueue_message" | "rooms.post" => params.get("attest"),
        "rooms.tool" if params["input"]["action"] == "post" => params["input"].get("attest"),
        _ => None,
    }
}
