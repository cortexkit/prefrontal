pub(super) use prefrontal_core_module::forwarding_provider::tool_display::Capture as DisplayCapture;

use super::{error_body_outcome, CoreState, HandlerOutcome, RouteContext};
use cortexkit_role_tool_provider::call::{validate_call_key, CALL_KEY_FIELD};
use prefrontal_core_module::{carrier_ops, tool_provider_errors};
use prefrontal_core_store::{
    runner_head::{RunnerHeadBinding, RunnerHeadSubscriptionBinding},
    CoreStoreError,
};
use subc_protocol::{scope::ScopeKind, ErrorBody, Principal};

fn head_runner_candidate(route: &RouteContext) -> Option<(&str, &str)> {
    let stamp = route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == ScopeKind::Head)?;
    let Principal::Reserved { module_id } = route.carrier.as_ref()? else {
        return None;
    };
    Some((stamp.attributes.agent_id.as_deref()?, module_id))
}

fn store_error(error: CoreStoreError) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}

pub(super) fn check_call_key(key: Option<&str>) -> Result<(), HandlerOutcome> {
    if let Some(key) = key {
        validate_call_key(key).map_err(|error| {
            error_body_outcome(tool_provider_errors::invalid_request(
                CALL_KEY_FIELD,
                error.to_string(),
            ))
        })?;
    }
    Ok(())
}

/// The head driven by this carrier, without its model and plan. It selects the
/// same row as [`route_runner_head_binding`]; reading a plan takes tens of
/// kilobytes of JSON, so a call that only needs its head's session or project
/// comes here. The answer routes a call and grants nothing: the plan can
/// change while the call waits, so [`check_runner_head_grant`] reads it again.
pub(super) fn route_runner_head(
    state: &CoreState,
    route: &RouteContext,
) -> Result<Option<RunnerHeadSubscriptionBinding>, ErrorBody> {
    let Some((agent_id, module_id)) = head_runner_candidate(route) else {
        return Ok(None);
    };
    let stored = state
        .store
        .runner_head_route(agent_id)
        .map_err(store_error)?
        .filter(|head| head.runner_module == module_id);
    if stored.is_some() {
        return Ok(stored);
    }
    state
        .store
        .staged_app_runner_head_route(agent_id, module_id)
        .map_err(store_error)
}

/// A tool that needs the full binding gets it only under the scope of the head
/// driven by this carrier. Prefer the stored binding when both sides of a
/// switch use the same runner. A different destination runner needs the staged
/// binding to fetch its plan before the switch commits.
pub(super) fn route_runner_head_binding(
    state: &CoreState,
    route: &RouteContext,
) -> Result<Option<RunnerHeadBinding>, ErrorBody> {
    let Some((agent_id, module_id)) = head_runner_candidate(route) else {
        return Ok(None);
    };
    let binding = state
        .store
        .runner_head_binding(agent_id)
        .map_err(store_error)?;
    if binding
        .as_ref()
        .is_some_and(|binding| binding.runner_module == module_id)
    {
        return Ok(binding);
    }
    state
        .store
        .staged_app_runner_head_binding(agent_id, module_id)
        .map_err(store_error)
}

/// `None` leaves non-runner carriers to the general carrier table.
pub(super) fn check_runner_head_grant(
    state: &CoreState,
    route: &RouteContext,
    operation: &str,
) -> Result<Option<Result<(), ErrorBody>>, ErrorBody> {
    let Some((agent_id, module_id)) = head_runner_candidate(route) else {
        return Ok(crate::app_operation::quick_sessions::check_runner_grant(
            state, route, operation,
        ));
    };
    if let Some(composition) = state
        .store
        .runner_head_carrier_composition(agent_id, module_id)
        .map_err(store_error)?
    {
        return Ok(Some(carrier_ops::check_runner_head_plan(
            route.carrier.as_ref(),
            module_id,
            &composition,
            operation,
        )));
    }
    let destination = state
        .store
        .staged_app_runner_head_binding(agent_id, module_id)
        .map_err(store_error)?;
    Ok(destination.map(|destination| {
        carrier_ops::check_runner_head_plan(
            route.carrier.as_ref(),
            module_id,
            &destination.plan["composition"],
            operation,
        )
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn runner_head_call_key_refusal_is_an_error_frame_naming_the_field() {
        for key in ["", "key with whitespace"] {
            match check_call_key(Some(key)) {
                Err(HandlerOutcome::ErrorWithDetail { code, detail, .. }) => {
                    assert_eq!(code, "invalid_request", "{key:?}");
                    assert_eq!(detail["field"], json!("call_key"), "{key:?}");
                }
                _ => panic!("expected a protocol error frame for {key:?}"),
            }
        }
        assert!(check_call_key(Some("call-1")).is_ok());
        assert!(check_call_key(None).is_ok());
    }
}
