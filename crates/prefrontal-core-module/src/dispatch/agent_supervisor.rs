use prefrontal_base::{agent_identity_relay::RelayFailure, agent_supervisor::SupervisorChange};
use prefrontal_core_store::agent_registry::AgentRole;
use serde_json::Value;

use crate::{
    error_outcome, operator_app_authority::operator_app, operator_confirmation,
    registry_error_outcome, result_outcome, CoreState, HandlerOutcome, RequestCtx, RouteContext,
    RouteSurface,
};

pub(crate) use prefrontal_base::agent_supervisor::OP;

pub(crate) async fn dispatch(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
    confirm_handle: Option<&subc_client_rs::ModuleHandle>,
    ctx: &RequestCtx,
) -> HandlerOutcome {
    if !route
        .is_some_and(|route| route.surface == RouteSurface::Management && route.scope.is_none())
        || !operator_app(route)
    {
        return error_outcome(
            "caller_not_admitted",
            "Only the Alfonso app on this computer can change who a Fonso reports to.",
        );
    }
    let Some(change) = SupervisorChange::from_params(&params) else {
        return error_outcome(
            "invalid_params",
            "agent.set_supervisor needs agent_id, supervisor_agent_id (an agent id, or null to clear it) and request_key.",
        );
    };
    if change.request_key.starts_with("hire-ask:") || change.request_key.starts_with("hire:") {
        return error_outcome(
            "request_key_reserved",
            "Request keys starting with hire: or hire-ask: belong to hires. Send a new request key.",
        );
    }
    let name = match state.store.get_agent_row(change.agent_id) {
        Ok(Some(agent))
            if agent.terminal.is_none()
                && matches!(agent.role, AgentRole::Head | AgentRole::WorkspaceHead) =>
        {
            agent.name
        }
        Ok(_) => {
            return error_outcome(
                "agent_not_found",
                "No live head or workspace head has that agent id on this computer.",
            )
        }
        Err(error) => {
            tracing::warn!(%error, "could not read the head for the supervisor change");
            return error_outcome(
                "store_error",
                "Prefrontal couldn't read its records, so nothing changed. Try again in a minute.",
            );
        }
    };
    let summary = format!("Agent Coordination: change who {name} reports to");
    if let Err(refusal) = operator_confirmation::confirm(confirm_handle, ctx, &summary).await {
        return refusal;
    }
    let relay = state.manager.assertion_identity_relay();
    match change.relay(relay.as_ref()).await {
        Ok(result) => result_outcome(result),
        Err(RelayFailure::Refused(error) | RelayFailure::VerifiedEntorhinalRefusal(error)) => {
            registry_error_outcome(
                prefrontal_base::agent_registry_ops::RegistryOpError::upstream(error),
            )
        }
        Err(RelayFailure::NotSent(error)) => {
            tracing::warn!(%error, "could not send the requested supervisor change");
            error_outcome(
                "relay_not_sent",
                "A part of CortexKit couldn't be reached, so nothing changed. Try again.",
            )
        }
        Err(RelayFailure::OutcomeUnknown(error)) => {
            tracing::warn!(%error, "could not confirm the requested supervisor change");
            error_outcome(
                "relay_outcome_unknown",
                "A part of CortexKit didn't answer, so the change may or may not have been made. Open the Fonso's details to check, or send the same request again.",
            )
        }
    }
}
