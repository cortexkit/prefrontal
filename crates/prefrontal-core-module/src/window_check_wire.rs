use super::{
    error_body_outcome, error_outcome, result_outcome, CoreState, HandlerOutcome, RouteContext,
    RouteSurface,
};
use prefrontal_core_module::window_check;
use serde_json::Value;

#[cfg(test)]
mod tests;

pub(super) async fn handle(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    // Checking a restart window does not grant the caller access as the person's app.
    let terminal = route.is_some_and(|route| {
        route.surface == RouteSurface::Management
            && matches!(route.carrier, Some(subc_protocol::Principal::Direct))
            && route.scope.is_none()
    });
    if !terminal {
        return error_outcome(
            window_check::OPERATOR_REQUIRED,
            window_check::OPERATOR_REFUSAL,
        );
    }
    match state.manager.window_check(params).await {
        Ok(value) => result_outcome(value),
        Err(error) => error_body_outcome(error),
    }
}
