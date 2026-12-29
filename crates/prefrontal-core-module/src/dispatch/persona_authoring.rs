#[cfg(test)]
use prefrontal_core_module::persona_authoring::{DELETE, LIST, READ, REQUEST_STATUS, SAVE};
use prefrontal_core_module::{
    manager_runtime::ManagerRuntime,
    persona_authoring::{PREVIEW, PUBLISH_PREPARE, SAVE_FOR_AGENT},
};
use serde_json::Value;
use std::sync::Arc;

use crate::{
    error_body_outcome, error_outcome, operator_app_authority::operator_route, result_outcome,
    HandlerOutcome, RouteContext,
};

#[cfg(test)]
mod samples;

pub(crate) fn admit(route: Option<&RouteContext>) -> Result<(), HandlerOutcome> {
    if operator_route(route) {
        Ok(())
    } else {
        Err(error_outcome(
            "caller_not_admitted",
            "Only your own apps can create or change personas.",
        ))
    }
}

pub(crate) async fn dispatch(
    manager: &Arc<ManagerRuntime>,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    if let Err(refusal) = admit(route) {
        return refusal;
    }
    if method == PREVIEW
        && params.get("agent_id").is_some()
        && route
            .and_then(|route| route.scope.as_ref())
            .is_some_and(|scope| {
                scope.attributes.agent_id.as_deref() != params["agent_id"].as_str()
            })
    {
        return error_outcome(
            "operator_required",
            "This app can't preview that Fonso's context.",
        );
    }
    let reply = if method == SAVE_FOR_AGENT {
        let agent = params["agent_id"].as_str().unwrap_or_default().to_owned();
        prefrontal_base::heap_future::heap_future(|| manager.save_persona_for_agent(params))
            .await
            .map_err(|error| crate::management_request::refusal_facts::fonso_state(error, &agent))
    } else if method == PUBLISH_PREPARE {
        // Writing and syncing a folder must not block other management calls,
        // including prepares that check whether this request reserved the release name.
        let manager = Arc::clone(manager);
        match tokio::task::spawn_blocking(move || {
            manager.dispatch_persona_authoring(PUBLISH_PREPARE, params)
        })
        .await
        {
            Ok(reply) => reply,
            Err(error) => {
                tracing::error!(%error, "persona release worker failed");
                return error_outcome(
                    "store_error",
                    "The release couldn't be prepared. Try again.",
                );
            }
        }
    } else {
        manager.dispatch_persona_authoring(method, params)
    };
    match reply {
        Ok(reply) => result_outcome(reply),
        Err(error) => error_body_outcome(error),
    }
}
