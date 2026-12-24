//! `session.describe`: a module that serves a session asks whom it belongs to.

use std::sync::Arc;

use prefrontal_base::session_description::{
    self as description, error_body, read_request, DescribeError, Refusal, OP,
};
use serde_json::Value;
use subc_client_rs::HandlerOutcome;
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
use subc_protocol::Principal;

use crate::{
    breaker_method_gate, error_body_outcome, error_outcome, now_ms, result_outcome, CoreState,
    RouteContext, RouteSurface,
};

/// How long a module waits before it asks a starting Prefrontal again.
const START_RETRY_MS: u64 = 1_000;

pub(super) fn operations() -> impl Iterator<Item = ManagementOperation> {
    std::iter::once(ManagementOperation {
        name: OP.to_owned(),
        kind: ManagementOperationKind::Query,
        description: Some("Describe a session to a module that serves it".to_owned()),
    })
}

fn refused(refusal: Refusal) -> HandlerOutcome {
    error_body_outcome(error_body(refusal))
}

/// Any module or program on this computer may ask on a route without a scope.
/// The ref is random and the daemon shows it only on routes opened under the
/// scope, so whoever names one serves that session. Connected Devices speaks
/// for phones, apps and other computers, and the desktop app carries the
/// daemon's stamp; neither serves a session.
fn may_ask(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| {
        route.surface == RouteSurface::Management
            && route.scope.is_none()
            && !route.fed_operator
            && !route.daemon_stamped_desktop
            && match &route.carrier {
                Some(Principal::Reserved { module_id }) => module_id != "callosum",
                Some(Principal::Direct) => true,
                _ => false,
            }
    })
}

/// The answer before the store is open. No route is bound that early, so there
/// is no caller to check yet.
pub(crate) fn before_start(params: &Value) -> HandlerOutcome {
    refused(match read_request(params) {
        Ok(_) => Refusal::not_ready(START_RETRY_MS),
        Err(refusal) => refusal,
    })
}

pub(crate) fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: &Value,
) -> HandlerOutcome {
    // The order is part of the contract: a caller who may not ask must not be
    // able to tell from the refusal whether a scope exists.
    let request = match read_request(params) {
        Ok(request) => request,
        Err(refusal) => return refused(refusal),
    };
    if !may_ask(route) {
        return refused(Refusal::scope_unknown());
    }
    if let Some(refusal) = breaker_method_gate(state.breaker.as_ref(), OP) {
        return refusal;
    }
    let described = description::describe(&state.store, &request, now_ms() as i64, |agent_id| {
        state.manager.head_role_package(agent_id)
    });
    let described = match described {
        Ok(described) => described,
        Err(DescribeError::Refused(refusal)) => return refused(refusal),
        Err(DescribeError::Store(error)) => {
            return error_outcome("store_error", error.to_string());
        }
    };
    if let Some(keep) = described.keep {
        // The caller waits inside a tool call's time budget, so the answer
        // doesn't wait for the store's writer.
        let store = Arc::clone(&state.store);
        tokio::task::spawn_blocking(move || {
            if let Err(error) = keep.write(&store, now_ms() as i64) {
                tracing::warn!(%error, "could not keep the description of a session's plan");
            }
        });
    }
    match serde_json::to_value(described.answer) {
        Ok(answer) => result_outcome(answer),
        Err(error) => error_outcome("encode_failed", error.to_string()),
    }
}

#[cfg(test)]
#[path = "session_describe_tests.rs"]
mod tests;
