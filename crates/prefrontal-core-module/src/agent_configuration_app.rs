use prefrontal_core_module::{agent_configuration, manager_runtime::ManagerRuntime};
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::{error_body_outcome, result_outcome, HandlerOutcome, RouteContext, RouteSurface};

use agent_configuration::{refusal, ReadTarget, CONFIGURE, READ};

pub(super) fn handles(method: &str) -> bool {
    matches!(method, READ | CONFIGURE)
}

pub(super) fn operations() -> impl Iterator<Item = ManagementOperation> {
    [
        (READ, ManagementOperationKind::Query),
        (CONFIGURE, ManagementOperationKind::Mutate),
    ]
    .into_iter()
    .map(|(name, kind)| ManagementOperation {
        name: name.into(),
        kind,
        description: None,
    })
}

pub(crate) fn admitted(route: Option<&RouteContext>) -> bool {
    use crate::operator_app_authority::operator_app;
    route.is_some_and(|route| {
        route.surface == RouteSurface::Management
            && route.scope.is_none()
            && operator_app(Some(route))
    })
}

pub(super) async fn serve(
    manager: &ManagerRuntime,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    if !admitted(route) {
        return error_body_outcome(refusal("operator_carrier_required"));
    }
    let result = if method == READ {
        if !params.is_object() {
            return error_body_outcome(refusal("invalid_params"));
        }
        match serde_json::from_value(params) {
            Ok(ReadTarget::Agent(request)) => manager.read_agent_configuration(request).await,
            Ok(ReadTarget::Persona { persona_id }) => {
                manager.read_persona_configuration(&persona_id).await
            }
            Ok(ReadTarget::NewPersona { extends, .. }) => {
                manager
                    .read_new_persona_configuration(extends.as_deref())
                    .await
            }
            Err(_) => Err(refusal("invalid_params")),
        }
    } else {
        match serde_json::from_value(params) {
            Ok(request) => manager
                .configure_agent(request)
                .await
                .map(|outcome| json!(outcome)),
            Err(_) => Err(refusal("invalid_params")),
        }
    };
    match result {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}
