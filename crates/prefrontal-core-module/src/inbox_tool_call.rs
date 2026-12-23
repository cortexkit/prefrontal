//! A head's or worker's `inbox` tool call, answered from core's inbox store.

use crate::{
    is_worker_runner_route, json_response, now_ms, tool_error_json, CoreState, HandlerOutcome,
    RouteContext, ToolCallEnvelope,
};
use serde_json::json;

pub(crate) fn handle_inbox_tool_call(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> HandlerOutcome {
    use prefrontal_core_module::inbox::{
        family_a::CoreTemplates,
        manifest::{self, Status},
        tools::{InboxToolRoute, InboxTools},
    };
    let tool_route = InboxToolRoute {
        session: &route.session,
        worker_route: is_worker_runner_route(route),
    };
    // The inbox list action's `family` filter accepts the families that moved to the
    // inbox, and bodies render with core's template catalog.
    let families = manifest::rows()
        .into_iter()
        .filter(|row| row.status == Status::Moved)
        .map(|row| row.family)
        .collect::<Vec<_>>();
    let templates = CoreTemplates::new(std::sync::Arc::clone(&state.store));
    let tools = InboxTools::new(&state.store, &templates, &families);
    match tools.call(&tool_route, &call.name, &call.arguments, now_ms() as i64) {
        Ok(value) => json_response(json!({
            "content":[{"type":"text","text":prefrontal_core_module::inbox::tools::render_reply(&call.arguments, &value)}],
            "isError":false,
        })),
        Err(refusal) => tool_error_json(
            refusal.code,
            format!("{}: {}", refusal.code, refusal.message),
            json!({"code": refusal.code, "message": refusal.message}),
        ),
    }
}
