//! Adapt the daemon's bound route to module-to-module operations.

use prefrontal_base::awaited_work;
use prefrontal_core_module::confirmation_push;
use subc_client_rs::HandlerOutcome;

use super::app_operation::{chat_commands, session_describe};
use super::{
    breaker_allows_method, error_body_outcome, error_outcome, now_ms, result_outcome,
    BreakerEvidence, CoreHandler, CoreState, DecodedRequest, RouteContext, RouteSurface,
};

pub(super) fn breaker_refusal(evidence: &BreakerEvidence) -> HandlerOutcome {
    error_outcome("breaker_active", evidence.message(now_ms()))
}

pub(super) fn breaker_method_gate(
    evidence: Option<&BreakerEvidence>,
    method: &str,
) -> Option<HandlerOutcome> {
    evidence
        .filter(|_| !breaker_allows_method(method))
        .map(breaker_refusal)
}

/// What a request gets while the store isn't open yet.
pub(super) fn before_start(request: &DecodedRequest) -> HandlerOutcome {
    match request {
        DecodedRequest::Management(Ok(envelope))
            if envelope.method == prefrontal_base::session_description::OP =>
        {
            session_describe::before_start(&envelope.params)
        }
        _ => error_outcome(
            "module_not_initialized",
            "prefrontal-core module has not completed initialization",
        ),
    }
}

/// Operations that decide themselves who may call them, before paired
/// computers and flow scopes are refused in general.
pub(super) fn serve_own_callers(
    state: &CoreState,
    route: Option<&RouteContext>,
    request: &DecodedRequest,
) -> Option<HandlerOutcome> {
    let DecodedRequest::Management(Ok(envelope)) = request else {
        return None;
    };
    if envelope.method == prefrontal_base::session_description::OP {
        return Some(session_describe::serve(state, route, &envelope.params));
    }
    if cortexkit_role_user_commands::MODULE_OPS.contains(&envelope.method.as_str())
        || envelope.method == chat_commands::kept_parts::OP
    {
        if let Err(error) = chat_commands::admit(route) {
            return Some(error_body_outcome(error));
        }
    }
    super::fleet_share::dispatch(state, route, envelope)
}

pub(super) async fn serve_confirmation_push(
    state: &CoreState,
    route: Option<&RouteContext>,
    request: DecodedRequest,
) -> Result<DecodedRequest, HandlerOutcome> {
    match request {
        DecodedRequest::Management(Ok(envelope))
            if confirmation_push::handles(&envelope.method) =>
        {
            let route = route.map(|route| confirmation_push::BoundRoute {
                management: route.surface == RouteSurface::Management,
                scoped: route.scope.is_some(),
                harness: &route.harness,
                principal: route.principal.as_deref(),
            });
            let method = &envelope.method;
            Err(confirmation_push::dispatch_bound(
                &state.manager,
                route,
                method,
                envelope.params,
                || breaker_method_gate(state.breaker.as_ref(), method),
                |result| match result {
                    Ok(value) => result_outcome(value),
                    Err(error) => error_body_outcome(error),
                },
            )
            .await)
        }
        other => Ok(other),
    }
}

pub(super) async fn serve_awaited_work(
    core: &CoreHandler,
    state: &CoreState,
    route: Option<&RouteContext>,
    method_hint: Option<&str>,
    body: &[u8],
) -> Option<HandlerOutcome> {
    if state.breaker.is_some() {
        return None;
    }
    let route = route.filter(|route| route.surface == RouteSurface::Management)?;
    let caller = awaited_work::Route {
        principal: route.carrier.as_ref(),
        scope: route.scope.as_ref(),
        module_id: &core.inner.module_id,
    };
    awaited_work::serve(method_hint, body, caller, &state.store, now_ms() as i64).await
}

pub(super) async fn serve_worker_escape(
    state: &CoreState,
    route: Option<&RouteContext>,
    method_hint: Option<&str>,
    body: &[u8],
) -> Option<HandlerOutcome> {
    if state.breaker.is_some() {
        return None;
    }
    let route = route.filter(|route| route.surface == RouteSurface::Management)?;
    let caller = prefrontal_base::worker_escape::Route {
        principal: route.carrier.as_ref(),
        scope: route.scope.as_ref(),
    };
    prefrontal_base::worker_escape::serve(method_hint, body, caller, &state.store, || {
        now_ms() as i64
    })
    .await
}
