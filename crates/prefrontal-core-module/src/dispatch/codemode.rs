use serde_json::Value;
use subc_protocol::ErrorBody;

use crate::codemode_head_runtime::{gather_op, op_with_attestation};
use crate::work_tool_runtime::ask_wake::ObservedAskWake;
use crate::{
    finish_spec_refire, CoreState, ManagerRuntime, RouteContext, OP_GATHER_CANCEL,
    OP_GATHER_WAIT_STATUS,
};

/// What a Fonso's own tools read or cancel by name through [`core_op`]. The
/// replies hold private text, and `athena.cancel_view` ends a consult, so the
/// module neither lists these among its served operations nor answers them to
/// a caller on the wire: there they are unknown methods.
pub(crate) const TOOL_OPERATIONS: [&str; 8] = [
    "ask.get_active_for_task",
    "athena.cancel_view",
    "athena.get_consult",
    "athena.render_view",
    "manager.list_tasks_for_parent",
    "work.campaign_view",
    "work.get",
    "work.render_prompt",
];

/// Call a core method for a runner-hosted head or a codemode program.
/// Gather status/cancel calls need the caller-checked wire handler; manager-owned
/// methods use asynchronous runtime dispatch, and the rest use synchronous store dispatch.
/// A `work.` prefix alone does not identify which dispatcher serves a method.
pub(crate) async fn core_op(
    state: &CoreState,
    route: &RouteContext,
    method: &str,
    params: Value,
) -> Result<Value, ErrorBody> {
    core_op_with_observed_ask(state, route, method, params, None).await
}

pub(crate) async fn core_op_with_observed_ask(
    state: &CoreState,
    route: &RouteContext,
    method: &str,
    params: Value,
    observed: Option<&ObservedAskWake>,
) -> Result<Value, ErrorBody> {
    if method == prefrontal_core_module::work_score_report::OP {
        if let Some(refusal) = crate::operator_app_authority::score_report_refusal(Some(route)) {
            return Err(refusal);
        }
    }
    if let Some(target) = crate::authority::tool_mutation(method, &params) {
        crate::authority::require_work_owner(state, Some(route), target)?;
    }
    let mut result = if matches!(method, OP_GATHER_WAIT_STATUS | OP_GATHER_CANCEL) {
        gather_op(state, Some(route), method, params)
    } else if ManagerRuntime::handles(method) {
        state
            .manager
            .dispatch_with_scope(route.scope.as_ref(), method, params)
            .await
            .map_err(|e| ErrorBody::new(e.code, e.message))
    } else {
        op_with_attestation(state, route, method, params, &[], observed).await
    };
    if method == "ask.prompt_campaign" {
        if let Ok(value) = result {
            result = Ok(finish_spec_refire(&state.manager, value).await);
        }
    }
    if method.starts_with("work.") {
        if let Ok(value) = &result {
            prefrontal_core_module::forwarding_provider::tool_display::note_work(value);
        }
    }
    result
}
