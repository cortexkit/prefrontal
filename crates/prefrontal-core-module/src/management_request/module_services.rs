//! Management operations served to modules on their own or a flow's route.

use super::*;
use prefrontal_core_module::inbox::{chat, module_post, voice_call};

#[cfg(test)]
#[path = "../voice_call_deliver_tests.rs"]
mod voice_call_deliver_tests;

pub(super) async fn chat(request: Request<'_>) -> HandlerOutcome {
    try_chat(&request, true)
        .await
        .expect("chat delivery always responds")
}

/// A refresh not sent on a module route falls back to operator admission.
pub(super) async fn try_chat(request: &Request<'_>, delivery: bool) -> Option<HandlerOutcome> {
    let Request {
        state,
        route_context,
        envelope,
        chat_request_hash,
        ..
    } = request;
    let route = route_context.as_ref();
    if operator_app_authority::operator_route(route) {
        return delivery.then(|| error_body_outcome(chat::not_permitted()));
    }
    let principal = route
        .filter(|route| route.surface == RouteSurface::Management)
        .and_then(|route| route.carrier.as_ref());
    let Some(subc_protocol::Principal::Reserved { module_id }) = principal else {
        return delivery.then(|| error_body_outcome(chat::not_permitted()));
    };
    let admitted = state
        .manager
        .daemon_catalog_modules()
        .await
        .is_ok_and(|entries| chat::catalog_admits(module_id, &entries));
    if !admitted {
        return Some(error_body_outcome(chat::not_permitted()));
    }
    let result = if delivery && envelope.method == chat::REVOKE_OP {
        chat::revoke(&state.store, module_id, &envelope.params, now_ms() as i64)
    } else if delivery {
        let hash = chat_request_hash.expect("chat.deliver params were hashed at the wire boundary");
        state
            .manager
            .dispatch_chat_deliver(module_id, &envelope.params, &hash)
    } else {
        match chat::refresh_agent(module_id, &envelope.params) {
            Ok(agent_id) => {
                state
                    .manager
                    .runner_head_refresh_chat(agent_id, module_id)
                    .await
            }
            Err(error) => Err(error),
        }
    };
    Some(result.map_or_else(error_body_outcome, result_outcome))
}

pub(super) async fn voice_call(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    serve_voice_call(&state, route_context.as_ref(), &envelope.params)
}

/// The words of a voice call come from the module that led it. The store checks
/// that the module held the call's lease; here it only has to be a module, on a
/// route of its own.
fn serve_voice_call(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: &Value,
) -> HandlerOutcome {
    let carrier = route
        .filter(|route| {
            route.surface == RouteSurface::Management
                && route.scope.is_none()
                && !operator_app_authority::operator_route(Some(route))
        })
        .and_then(|route| route.carrier.as_ref());
    let Some(subc_protocol::Principal::Reserved { module_id }) = carrier else {
        return error_body_outcome(voice_call::not_permitted());
    };
    voice_call::deliver(&state.store, module_id, params, now_ms() as i64)
        .map_or_else(error_body_outcome, result_outcome)
}

pub(super) async fn module_notice(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match state
        .manager
        .dispatch_module_notice(
            route_context
                .as_ref()
                .filter(|route| route.surface == RouteSurface::Management)
                .and_then(|route| route.principal.as_deref()),
            &envelope.method,
            envelope.params,
        )
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn permissions(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let caller = route_context
        .as_ref()
        .filter(|route| route.surface == RouteSurface::Management && route.scope.is_none())
        .and_then(|route| route.carrier.as_ref());
    let reply = state
        .manager
        .dispatch_permissions(caller, &envelope.method, &envelope.params);
    reply.map_or_else(error_body_outcome, result_outcome)
}

pub(super) async fn sidekick_stop(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    sidekick_module_stop_route::dispatch(
        &state.manager,
        route_context.as_ref(),
        &envelope.method,
        envelope.params,
    )
}

pub(super) async fn harness_delivery(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match state.manager.dispatch_harness_delivery(
        route_context
            .as_ref()
            .and_then(|route| route.carrier.as_ref()),
        &envelope.method,
        envelope.params,
    ) {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn inbox(request: Request<'_>) -> HandlerOutcome {
    let Request {
        handler,
        state,
        route_context,
        envelope,
        ..
    } = request;
    let route = route_context.as_ref();
    let caller = module_post::Caller {
        principal: route.and_then(|route| route.carrier.as_ref()),
        route_scope: route.and_then(|route| route.scope.as_ref()),
    };
    let services = module_post::Services {
        store: Arc::clone(&state.store),
        served_by: handler.inner.served_by.get().map(|port| port.as_ref()),
        core_module_id: &handler.inner.module_id,
        now_ms: now_ms() as i64,
    };
    match module_post::dispatch(&envelope.method, envelope.params, caller, services).await {
        Ok(result) => result_outcome(result),
        Err(refusal) => match refusal.detail {
            Some(detail) => HandlerOutcome::ErrorWithDetail {
                code: refusal.code.as_str().to_owned(),
                message: refusal.message,
                detail,
            },
            None => error_outcome(refusal.code.as_str(), refusal.message),
        },
    }
}

pub(super) async fn codemode_scope(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match state
        .manager
        .dispatch_codemode_scope(
            route_context
                .as_ref()
                .and_then(|route| route.carrier.as_ref()),
            &envelope.method,
            envelope.params,
        )
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn workspace_document(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let route = route_context.as_ref();
    match state
        .manager
        .dispatch_workspace_document(
            route.and_then(|route| route.carrier.as_ref()),
            route.is_some_and(|route| route.surface == RouteSurface::Management),
            route.is_some_and(operator_app_authority::operator_desktop),
            envelope.params,
        )
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) if error.code == "workspace_index_unavailable" => {
            HandlerOutcome::ErrorWithDetail {
                code: error.code.into(),
                message: error.message,
                detail: json!({"retryable": true, "retry_after_ms": 60_000}),
            }
        }
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn session_notice(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match state
        .manager
        .dispatch_session_notice(
            route_context
                .as_ref()
                .and_then(|route| route.carrier.as_ref()),
            envelope.params,
        )
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn events(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match state.manager.dispatch_events_get(
        route_context
            .as_ref()
            .and_then(|route| route.carrier.as_ref()),
        route_context
            .as_ref()
            .and_then(|route| route.scope.as_ref()),
        envelope.params,
    ) {
        Ok(result) => result_outcome(result),
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn flow_sink(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match state
        .manager
        .dispatch_flow_sink_scoped(
            route_context
                .as_ref()
                .and_then(|route| route.principal.as_deref()),
            route_context
                .as_ref()
                .and_then(|route| route.scope.as_ref()),
            &envelope.method,
            envelope.params,
        )
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error.into()),
    }
}
