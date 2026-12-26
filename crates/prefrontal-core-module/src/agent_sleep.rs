use std::future::Future;

use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    ErrorBody, Principal,
};

use crate::{error_body_outcome, now_ms, result_outcome, CoreState, RouteContext, RouteSurface};

pub(super) const METHOD: &str = "agent.sleep";

pub(super) fn operation() -> ManagementOperation {
    ManagementOperation {
        name: METHOD.into(),
        kind: ManagementOperationKind::Query,
        description: None,
    }
}

/// Whether the person has put the Fonso of a chat to sleep. The module that
/// serves the chats keeps a message while the chat's runner is down, and asks
/// before it repeats that message: it must not start a turn of a sleeping Fonso.
pub(super) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    let principal = route
        .filter(|route| route.surface == RouteSurface::Management && route.scope.is_none())
        .and_then(|route| route.carrier.as_ref());
    let modules = state.manager.daemon_catalog_modules();
    match read(&state.store, principal, modules, params, now_ms() as i64).await {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}

fn unavailable(error: impl std::fmt::Debug) -> ErrorBody {
    tracing::warn!(?error, "could not read whether a Fonso sleeps");
    ErrorBody::new(
        "store_unavailable",
        "Agent Coordination couldn't read whether this Fonso sleeps. Try again.",
    )
}

async fn read<E: std::fmt::Debug>(
    store: &AlfonsoCoreStore,
    principal: Option<&Principal>,
    modules: impl Future<Output = Result<Vec<Value>, E>>,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    if !super::is_app_server(principal, modules)
        .await
        .map_err(unavailable)?
    {
        return Err(ErrorBody::new(
            "occipital_required",
            "Only Chat Views on this computer can ask whether a Fonso sleeps.",
        ));
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Chat {
        runner: String,
        harness: String,
        session: String,
    }
    let chat: Chat = serde_json::from_value(params).map_err(|_| {
        ErrorBody::new(
            "invalid_params",
            "The request has missing or invalid fields.",
        )
    })?;
    let since = store
        .chat_agent_sleeping_since(&chat.runner, &chat.harness, &chat.session, now)
        .map_err(unavailable)?;
    Ok(match since {
        Some(since_ms) => json!({"asleep": true, "since_ms": since_ms}),
        None => json!({"asleep": false}),
    })
}

#[cfg(test)]
#[path = "agent_sleep/tests.rs"]
mod tests;
