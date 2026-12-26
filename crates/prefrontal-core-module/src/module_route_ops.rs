//! Adapt the daemon's bound route to module-to-module operations.

use std::sync::Arc;

use prefrontal_base::awaited_work;
use prefrontal_core_module::confirmation_push;
use prefrontal_core_module::inbox::{chat, module_post, voice_call};
use subc_client_rs::HandlerOutcome;
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use super::app_operation::session_describe;
use super::{
    breaker_allows_method, error_body_outcome, error_outcome, now_ms, result_outcome,
    BreakerEvidence, CoreHandler, CoreState, DecodedRequest, MethodEnvelope, RouteContext,
    RouteSurface,
};

/// The operations served by [`serve_chat`] and [`serve_voice_call`].
pub(super) fn operations() -> [ManagementOperation; 2] {
    [
        ManagementOperation {
            name: chat::OP.into(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        },
        voice_call::operation(),
    ]
}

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

pub(super) async fn serve_chat(
    state: &CoreState,
    route: Option<&RouteContext>,
    envelope: &MethodEnvelope,
    chat_request_hash: Option<[u8; 32]>,
) -> Option<HandlerOutcome> {
    let delivery = envelope.method == chat::OP;
    if !delivery && envelope.method != prefrontal_core_module::runner_head_refresh::OP_REFRESH {
        return None;
    }
    if super::operator_app_authority::operator_route(route) {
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
    let result = if delivery {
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
    Some(match result {
        Ok(value) => result_outcome(value),
        Err(error) => error_body_outcome(error),
    })
}

/// The words of a voice call come from the module that led it. The store checks
/// that the module held the call's lease; here it only has to be a module, on a
/// route of its own.
pub(super) fn serve_voice_call(
    state: &CoreState,
    route: Option<&RouteContext>,
    envelope: &MethodEnvelope,
) -> Option<HandlerOutcome> {
    if envelope.method != voice_call::OP {
        return None;
    }
    let carrier = route
        .filter(|route| {
            route.surface == RouteSurface::Management
                && route.scope.is_none()
                && !super::operator_app_authority::operator_route(Some(route))
        })
        .and_then(|route| route.carrier.as_ref());
    let Some(subc_protocol::Principal::Reserved { module_id }) = carrier else {
        return Some(error_body_outcome(voice_call::not_permitted()));
    };
    let reply = voice_call::deliver(&state.store, module_id, &envelope.params, now_ms() as i64);
    Some(reply.map_or_else(error_body_outcome, result_outcome))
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

pub(super) async fn serve_inbox(
    core: &CoreHandler,
    state: &CoreState,
    route: Option<&RouteContext>,
    envelope: MethodEnvelope,
) -> HandlerOutcome {
    let caller = module_post::Caller {
        principal: route.and_then(|route| route.carrier.as_ref()),
        route_scope: route.and_then(|route| route.scope.as_ref()),
    };
    let services = module_post::Services {
        store: Arc::clone(&state.store),
        served_by: core.inner.served_by.get().map(|port| port.as_ref()),
        core_module_id: &core.inner.module_id,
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

#[cfg(test)]
#[path = "voice_call_deliver_tests.rs"]
mod voice_call_deliver_tests;
