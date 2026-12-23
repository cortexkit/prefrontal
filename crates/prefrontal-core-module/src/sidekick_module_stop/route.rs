use super::{
    error_body_outcome, result_outcome, HandlerOutcome, ManagerRuntime, RouteContext, RouteSurface,
    Value,
};

pub(super) fn dispatch(
    manager: &ManagerRuntime,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    // Both fields come from the daemon's bind request, not the method body.
    let route = route
        .filter(|route| route.surface == RouteSurface::Management)
        .map(
            |route| prefrontal_core_module::sidekick_module_stop::ManagementCarrier {
                principal: route.carrier.as_ref(),
                scope: route.scope.as_ref().map(|stamp| &stamp.kind),
            },
        );
    match prefrontal_core_module::sidekick_module_stop::dispatch(manager, route, method, params) {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}
