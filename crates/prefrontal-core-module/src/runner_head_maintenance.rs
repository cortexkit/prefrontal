use super::RouteContext;
use crate::operator_app_authority::{operator_desktop, operator_route, LOCAL_DESKTOP_OPERATOR};
use crate::operator_confirmation::CONFIRMED_TERMINAL_ACTOR;
use prefrontal_core_module::agent_registry_ops::OP_SET_PERSONA;
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_module::runner_head::{
    OP_FLUSH, OP_MODEL_CHANGE_COSTS, OP_PENDING_CHANGES, OP_SET_MODEL,
};
use serde_json::Value;
use subc_protocol::ErrorBody;

/// Who calls on a route, by what the daemon attested at its bind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Caller<'a> {
    /// A Fonso, a worker, a flow or a paired computer, under its own scope.
    Scoped,
    /// The person's desktop app, or their paired phone or app.
    PersonsApp,
    /// A module that holds the launch nonce of its reserved id.
    Module(&'a str),
    /// Any other program of the same user. The harness and the session that it
    /// names are its own choice and prove nothing.
    Plain,
}

/// The one place that tells callers apart. A principal that this version doesn't
/// know and a missing one prove nothing either, so such a caller is a plain one.
pub(super) fn route_caller(route: &RouteContext) -> Caller<'_> {
    if route.scope.is_some() {
        return Caller::Scoped;
    }
    if operator_route(Some(route)) {
        return Caller::PersonsApp;
    }
    match &route.carrier {
        Some(subc_protocol::Principal::Reserved { module_id }) => Caller::Module(module_id),
        _ => Caller::Plain,
    }
}

pub(super) fn terminal_route(route: &RouteContext) -> bool {
    matches!(route_caller(route), Caller::Plain)
}

/// A plain program that the daemon attested. What only plain programs are given,
/// such as the end of their own hold, asks for the daemon's mark as well.
pub(super) fn attested_terminal_route(route: &RouteContext) -> bool {
    terminal_route(route) && matches!(route.carrier, Some(subc_protocol::Principal::Direct))
}

/// Whether a caller without a scope that isn't a module may use `operation`. The
/// person's app may, and its handler decides the rest. A plain program may only
/// where the gates before the carrier table let it through.
pub(super) fn admits_without_scope(route: &RouteContext, operation: &str, params: &Value) -> bool {
    match route_caller(route) {
        Caller::PersonsApp => true,
        Caller::Plain if route.surface == crate::RouteSurface::ToolProvider => {
            crate::tool_call_dispatch::open_to_plain_programs(operation)
        }
        Caller::Plain => {
            crate::operator_confirmation::plain_write_refusal(Some(route), operation).is_none()
                && crate::operator_app_authority::admit_local_app_request(
                    operation,
                    params,
                    Some(route),
                )
                .is_ok()
        }
        Caller::Scoped | Caller::Module(_) => false,
    }
}

pub(super) async fn dispatch(
    runtime: &ManagerRuntime,
    method: &str,
    params: Value,
    route: Option<&RouteContext>,
    confirmed: bool,
) -> Result<Value, ErrorBody> {
    let operator = operator_route(route) && route.is_some_and(|route| route.scope.is_none());
    let maintenance = operator || route.is_some_and(attested_terminal_route);
    match method {
        OP_SET_PERSONA => {
            let actor = route.filter(|_| operator).map(|route| {
                if operator_desktop(route) {
                    LOCAL_DESKTOP_OPERATOR
                } else {
                    route.session.as_str()
                }
            });
            let app_agent = crate::operator_app_authority::operator_app(route)
                .then(|| params["agent_id"].as_str().map(str::to_owned))
                .flatten();
            runtime
                .agent_set_persona(
                    params,
                    actor.or(confirmed.then_some(CONFIRMED_TERMINAL_ACTOR)),
                )
                .await
                .map_err(|error| match app_agent {
                    Some(agent) => {
                        crate::management_request::refusal_facts::fonso_state(error, &agent)
                    }
                    None => error,
                })
        }
        OP_PENDING_CHANGES => {
            runtime
                .runner_head_pending_changes(params, maintenance)
                .await
        }
        OP_MODEL_CHANGE_COSTS => {
            runtime
                .runner_head_model_change_costs(params, maintenance)
                .await
        }
        OP_FLUSH => {
            runtime
                .runner_head_flush(params, operator || confirmed)
                .await
        }
        OP_SET_MODEL => {
            runtime
                .runner_head_set_model(params, operator || confirmed)
                .await
        }
        _ => unreachable!("maintenance dispatch requires a registered operation"),
    }
}
