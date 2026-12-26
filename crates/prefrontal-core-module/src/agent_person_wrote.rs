use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    ErrorBody, Principal,
};

use crate::{error_body_outcome, now_ms, result_outcome, CoreState, RouteContext};

pub(super) const METHOD: &str = "agent.person_wrote";

pub(super) fn operation() -> ManagementOperation {
    ManagementOperation {
        name: METHOD.into(),
        kind: ManagementOperationKind::Mutate,
        description: None,
    }
}

/// Only Chat Views (`reserved:occipital`) may report a person's message, on its
/// plain unscoped route with no session bound to it. A scope, a session or any
/// other principal gets the refusal other module-only operations give.
fn caller_admitted(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| {
        route.scope.is_none()
            && route.session.is_empty()
            && matches!(&route.carrier, Some(Principal::Reserved { module_id }) if module_id == "occipital")
    })
}

pub(super) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    match run(&state.store, route, params, now_ms() as i64) {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}

fn run(
    store: &AlfonsoCoreStore,
    route: Option<&RouteContext>,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    if !caller_admitted(route) {
        return Err(ErrorBody::new(
            "occipital_required",
            "Only Chat Views on this computer can report that the person wrote.",
        ));
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        runner: String,
        harness: String,
        session: String,
        written_at_ms: i64,
    }
    let request: Request = serde_json::from_value(params).map_err(|_| {
        ErrorBody::new(
            "invalid_params",
            "Give runner, harness, session and written_at_ms, and nothing else.",
        )
    })?;
    let reply = store
        .inbox_person_wrote(
            &request.runner,
            &request.harness,
            &request.session,
            request.written_at_ms,
            now,
        )
        .map_err(|error| {
            tracing::warn!(?error, "agent.person_wrote failed");
            // An error, never {woke:false}, so the caller repeats rather than
            // leaving a message undelivered behind a Sleep it failed to end.
            ErrorBody::new(
                "store_unavailable",
                "The person's message couldn't be noted. Send this again.",
            )
        })?;
    Ok(json!({"woke": reply.woke, "held": reply.held}))
}

#[cfg(test)]
#[path = "agent_person_wrote/tests.rs"]
mod tests;
