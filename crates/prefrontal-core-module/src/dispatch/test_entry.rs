use super::*;

// Unit tests exercise the root router without a bound route or workspace roster;
// the serving path enters through the roster-aware dispatcher in `dispatch.rs`.
pub fn dispatch(
    method: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    dispatch_with_route_binding(method, params, store, route_project_root, None)
}

pub(super) fn dispatch_with_route_binding(
    method: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    route_binding: Option<&RouteBindingSnapshot>,
) -> Result<Value, OpError> {
    dispatch_with_route_binding_with_workspace_roster(
        method,
        params,
        store,
        route_project_root,
        route_binding,
        None,
        &[],
    )
}
