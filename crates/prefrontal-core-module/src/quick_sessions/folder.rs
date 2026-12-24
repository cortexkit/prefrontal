use std::future::Future;

use prefrontal_base::fetch_plan::app_server;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    ErrorBody, Principal,
};

use crate::{error_body_outcome, result_outcome, CoreState, RouteContext};

pub(super) const METHOD: &str = "quick_session.folder";

pub(super) fn operation() -> ManagementOperation {
    ManagementOperation {
        name: METHOD.into(),
        kind: ManagementOperationKind::Query,
        description: None,
    }
}

pub(super) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    let principal = route.and_then(|route| route.carrier.as_ref());
    match read(
        &state.store,
        principal,
        state.manager.daemon_catalog_modules(),
        params,
    )
    .await
    {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}

fn caller_refusal() -> ErrorBody {
    ErrorBody::new(
        "occipital_required",
        "Only Chat Views on this computer can read a quick session's folder.",
    )
}

fn unavailable(error: impl std::fmt::Debug) -> ErrorBody {
    tracing::warn!(?error, "quick session folder lookup failed");
    ErrorBody::new(
        "session_store_unavailable",
        "Prefrontal couldn't finish this quick-session request. Try again.",
    )
}

async fn read<E: std::fmt::Debug>(
    store: &AlfonsoCoreStore,
    principal: Option<&Principal>,
    modules: impl Future<Output = Result<Vec<Value>, E>>,
    params: Value,
) -> Result<Value, ErrorBody> {
    let Some(Principal::Reserved { module_id }) = principal else {
        return Err(caller_refusal());
    };
    let modules = modules.await.map_err(unavailable)?;
    if app_server::select(&modules) != Some(module_id.as_str()) {
        return Err(caller_refusal());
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
    let row = store
        .quick_session_for_chat(&chat.runner, &chat.harness, &chat.session)
        .map_err(unavailable)?
        .ok_or_else(|| ErrorBody::new("session_unknown", "No open quick session has this name."))?;
    let mut reply = json!({"folder":row.folder});
    if let Some(project_id) = row.project_id {
        reply["project_id"] = json!(project_id);
    }
    Ok(reply)
}

#[cfg(test)]
#[path = "tests/folder.rs"]
mod tests;
#[cfg(test)]
pub(super) use tests::samples;
