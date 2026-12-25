use std::future::Future;

use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    ErrorBody, Principal,
};

use crate::{error_body_outcome, result_outcome, CoreState, RouteContext};

pub(super) const METHOD: &str = "agent.chat_switches";

pub(super) fn operation() -> ManagementOperation {
    ManagementOperation {
        name: METHOD.into(),
        kind: ManagementOperationKind::Query,
        description: None,
    }
}

/// Which chats of a Fonso followed one another, so that the module that keeps
/// undelivered messages can bring them along to the new chat.
pub(super) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    let principal = route.and_then(|route| route.carrier.as_ref());
    let modules = state.manager.daemon_catalog_modules();
    match read(&state.store, principal, modules, params).await {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}

fn unavailable(error: impl std::fmt::Debug) -> ErrorBody {
    tracing::warn!(?error, "could not read a Fonso's changes of harness");
    ErrorBody::new(
        "store_unavailable",
        "Agent Coordination couldn't read this Fonso's changes of harness. Try again.",
    )
}

async fn read<E: std::fmt::Debug>(
    store: &AlfonsoCoreStore,
    principal: Option<&Principal>,
    modules: impl Future<Output = Result<Vec<Value>, E>>,
    params: Value,
) -> Result<Value, ErrorBody> {
    if !super::is_app_server(principal, modules)
        .await
        .map_err(unavailable)?
    {
        return Err(ErrorBody::new(
            "occipital_required",
            "Only Chat Views on this computer can read a Fonso's changes of harness.",
        ));
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        agent_id: String,
    }
    let request: Request = serde_json::from_value(params).map_err(|_| {
        ErrorBody::new(
            "invalid_params",
            "The request has missing or invalid fields.",
        )
    })?;
    let switches = store
        .agent_chat_switches(&request.agent_id)
        .map_err(unavailable)?;
    Ok(json!({ "switches": switches }))
}

#[cfg(test)]
#[path = "chat_switches/tests.rs"]
mod tests;
