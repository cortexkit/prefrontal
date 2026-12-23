use super::*;

/// Told to a head whose tool list still routes browser, computer or search
/// through prefrontal, which no longer serves them.
pub(crate) const STALE_RELAY_MESSAGE: &str = "This tool now comes straight from the module that owns it, and this chat's tool list hasn't switched over yet. It works again once the list updates, which happens on its own; don't retry it in this turn.";

/// Refuse calls from a cached head plan before any lookup of core's current tools.
pub(super) async fn retired_runner_head_relay_refusal(
    state: &CoreState,
    route: &RouteContext,
    name: &str,
) -> Option<subc_protocol::ErrorBody> {
    if !prefrontal_core_module::carrier_ops::is_retired_runner_head_relay(name) {
        return None;
    }
    match route_runner_head_binding(state, route) {
        Ok(Some(binding)) => {
            // The refusal tells the model its tool list updates on its own.
            // While the head's plan still routes this tool through core, ask
            // the plan watcher to recompose it, so the tool moves to its
            // owner under the runner's usual apply rules.
            if prefrontal_core_module::carrier_ops::retired_relays_in_plan(&binding.plan)
                .any(|tool| tool == name)
            {
                state
                    .manager
                    .request_runner_head_recompose(&binding.agent_id);
            }
            Some(
                subc_protocol::ErrorBody::new(
                    prefrontal_core_module::tool_provider_errors::TOOL_SCHEMA_CHANGED,
                    STALE_RELAY_MESSAGE,
                )
                .with_detail(json!({"tool": name})),
            )
        }
        Ok(None) => None,
        Err(error) => Some(error),
    }
}

/// A core-served tool call, with the tool-provider role's version and schema checks.
pub(super) async fn handle_forwarding_call(
    state: &CoreState,
    route: &RouteContext,
    body: &[u8],
    keepalive: Option<Arc<dyn prefrontal_core_module::call_keepalive::Keepalive>>,
) -> HandlerOutcome {
    use prefrontal_core_module::forwarding_provider::{self as forwarding, RouteOutcome};
    let request: subc_protocol::tool_call::ToolCallRequest = match serde_json::from_slice(body) {
        Ok(request) => request,
        Err(error) => {
            return error_body_outcome(
                prefrontal_core_module::tool_provider_errors::invalid_request(
                    "arguments",
                    format!("invalid tool call: {error}"),
                ),
            )
        }
    };
    if let Some(refusal) = retired_runner_head_relay_refusal(state, route, &request.name).await {
        return error_body_outcome(refusal);
    }
    let Some(tool) = forwarding::ForwardingTool::from_name(&request.name) else {
        return error_body_outcome(prefrontal_core_module::tool_provider_errors::unknown_tool(
            &request.name,
        ));
    };
    let control_call = ToolCallEnvelope {
        name: request.name.clone(),
        arguments: request.arguments.clone(),
        call_key: request.call_key.clone(),
        ..Default::default()
    };
    let _open = state.tool_control.begin(route, &control_call);
    let pin = match cortexkit_role_tool_provider::call::check_versioned_call(&request) {
        Ok(pin) => pin,
        Err(body) => return error_body_outcome(body),
    };
    // A sidekick's plan carries the search provider's own definition of
    // `web_search`, not core's, so only the provider can tell whether it is out
    // of date. It checks the arguments of every call.
    if let Some(pin) = pin.filter(|_| tool != forwarding::ForwardingTool::WebSearch) {
        let served = match forwarding_tools_now(state).await {
            Ok(served) => served,
            Err(outcome) => return outcome,
        };
        if let Err(body) = forwarding::check_versioned_pin(&pin, &served) {
            return error_body_outcome(body);
        }
    }
    if tool == forwarding::ForwardingTool::ChangedText {
        // `changed_text` serves only the sidekick lead and review sessions
        // that core itself opened; the calling Broca session identifies which
        // of their capture states the call reads.
        return match state
            .manager
            .sidekick_changed_text_call(&route.session, request.arguments.clone(), keepalive)
            .await
        {
            Ok(text) => reader_tool_result(text, None),
            Err(error) => reader_tool_result(error, Some("changed_text_refused")),
        };
    }
    let caller = route.caller_project_from_stamp_or_unstamped_route();
    if forwarding::reader_tools::NAMES.contains(&request.name.as_str()) {
        let stored_root = state.manager.sidekick_reader_root(&route.session);
        let Some(root) = stored_root.as_deref().or(caller.folder) else {
            return error_body_outcome(project_required());
        };
        return match state
            .manager
            .reader_tool_call_with_keepalive(
                &route.session,
                root,
                request.name.clone(),
                request.arguments.clone(),
                keepalive,
            )
            .await
        {
            Ok(text) => reader_tool_result(text, None),
            Err(error) => reader_tool_result(error, Some("reader_tool_failed")),
        };
    }
    let reply = state
        .manager
        .web_search_call_scoped(route.scope.as_ref(), &route.session, || {
            let folder = caller.folder.ok_or_else(|| {
                prefrontal_core_module::web_search_relay::WebSearchRelayError {
                    code: "project_required",
                    message: project_required().message,
                }
            })?;
            let mut params = forwarding::relay_params(
                &route.session,
                folder,
                caller.project_id,
                &request.arguments,
                request
                    .origin
                    .as_ref()
                    .and_then(|origin| origin.message_position.as_ref()),
            );
            prefrontal_core_module::relay_custody::stamp_forwarding_origin(
                &mut params,
                route.carrier.as_ref(),
                request.call_key.as_deref(),
                None,
            );
            Ok(params)
        })
        .await;
    match forwarding::web_search_outcome(reply) {
        RouteOutcome::Response(bytes) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(value) => json_response(forwarding::response_value(value, route.tool_result_v1)),
            Err(_) => json_response(forwarding::response_value(
                prefrontal_core_module::tool_result_pages::result(
                    prefrontal_core_module::reader_result::text(
                        &request.name,
                        &prefrontal_core_module::reader_result::target(&request.arguments),
                        String::from_utf8_lossy(&bytes).into_owned(),
                    ),
                    Some("relay_invalid_reply"),
                    None,
                ),
                route.tool_result_v1,
            )),
        },
        RouteOutcome::Error(body) => error_body_outcome(body),
    }
}
