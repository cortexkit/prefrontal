use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{ErrorBody, Principal};

use crate::{error_body_outcome, result_outcome, RouteContext, RouteSurface};

pub(crate) const METHOD: &str = "session.kept_on_restore";

pub(crate) fn serve(
    store: &AlfonsoCoreStore,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    if !route.is_some_and(|route| {
        route.surface == RouteSurface::Management
            && route.scope.is_none()
            && matches!(&route.carrier, Some(Principal::Reserved { module_id }) if module_id == "occipital")
    }) {
        return error_body_outcome(ErrorBody::new("occipital_required", "Only Chat Views can ask this."));
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        restore_run: String,
    }

    let request = match serde_json::from_value::<Request>(params) {
        Ok(request) if !request.restore_run.trim().is_empty() => request,
        _ => {
            return error_body_outcome(ErrorBody::new(
                "invalid_params",
                "The request has missing or invalid fields.",
            ))
        }
    };
    match store.kept_on_restore(&request.restore_run) {
        Ok(Some(reply)) => result_outcome(json!(reply)),
        Ok(None) => error_body_outcome(ErrorBody::new(
            "unknown_restore_run",
            "This isn't the last restore on this computer.",
        )),
        Err(error) => {
            tracing::warn!(%error, "session.kept_on_restore failed");
            error_body_outcome(ErrorBody::new(
                "store_unavailable",
                "The list couldn't be read. Try again.",
            ))
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
