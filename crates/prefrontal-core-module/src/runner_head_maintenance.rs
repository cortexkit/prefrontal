use super::RouteContext;
use crate::operator_app_authority::{operator_desktop, operator_route, LOCAL_DESKTOP_OPERATOR};
use crate::operator_confirmation::CONFIRMED_TERMINAL_ACTOR;
use prefrontal_core_module::agent_registry_ops::OP_SET_PERSONA;
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_module::runner_head::{
    OP_FLUSH, OP_PENDING_CHANGES, OP_SET_MODEL, OP_SWITCH_HARNESS,
};
use serde_json::Value;
use subc_protocol::ErrorBody;

pub(super) fn handles(method: &str) -> bool {
    matches!(
        method,
        OP_SET_MODEL | OP_FLUSH | OP_PENDING_CHANGES | OP_SET_PERSONA | OP_SWITCH_HARNESS
    )
}

/// A plain connection has no scope or daemon-attested app/device identity.
/// The caller's harness label cannot attest a paired device.
pub(super) fn terminal_route(route: &RouteContext) -> bool {
    matches!(route.carrier, Some(subc_protocol::Principal::Direct))
        && route.scope.is_none()
        && !route.fed_operator
        && !operator_desktop(route)
}

pub(super) async fn dispatch(
    runtime: &ManagerRuntime,
    method: &str,
    params: Value,
    route: Option<&RouteContext>,
    confirmed: bool,
) -> Result<Value, ErrorBody> {
    let operator = operator_route(route) && route.is_some_and(|route| route.scope.is_none());
    let maintenance = operator || route.is_some_and(terminal_route);
    match method {
        OP_SET_PERSONA => {
            let actor = route.filter(|_| operator).map(|route| {
                if operator_desktop(route) {
                    LOCAL_DESKTOP_OPERATOR
                } else {
                    route.session.as_str()
                }
            });
            runtime
                .agent_set_persona(
                    params,
                    actor.or(confirmed.then_some(CONFIRMED_TERMINAL_ACTOR)),
                )
                .await
        }
        OP_PENDING_CHANGES => {
            runtime
                .runner_head_pending_changes(params, maintenance)
                .await
        }
        OP_FLUSH => {
            runtime
                .runner_head_flush(params, operator || confirmed)
                .await
        }
        OP_SWITCH_HARNESS => {
            runtime
                .runner_head_switch_harness(params, operator || confirmed)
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
