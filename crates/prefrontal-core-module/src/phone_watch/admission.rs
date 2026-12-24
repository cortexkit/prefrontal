use super::{CoreState, HandlerOutcome, RouteContext, Value, WatchOp};
use crate::{MethodEnvelope, SessionStateStamp};

/// Apply the read operation's admission and return the parameters it would dispatch.
pub(super) fn admit(
    state: &CoreState,
    module_id: &str,
    route: Option<&RouteContext>,
    op: WatchOp,
    read_params: Value,
) -> Result<Value, HandlerOutcome> {
    if op == WatchOp::HarnessSwitch {
        return crate::harness_switch_app::admit(route)
            .map(|()| read_params)
            .map_err(crate::harness_switch_app::Refusal::outcome);
    }
    if op == WatchOp::AgentConfiguration {
        use crate::app_operation::agent_configuration_app::admitted;
        if !admitted(route) {
            return Err(crate::error_body_outcome(
                prefrontal_core_module::agent_configuration::refusal("operator_carrier_required"),
            ));
        }
        return Ok(read_params);
    }
    if op == WatchOp::PersonaList {
        crate::dispatch::persona_authoring::admit(route)?;
        return Ok(read_params);
    }
    let mut envelope = MethodEnvelope {
        method: op.read_method().to_string(),
        params: read_params,
        payload: None,
    };
    // `board.versions_watch` admits each resolved board owner under `board.state`.
    let stamp = if op == WatchOp::BoardVersions {
        SessionStateStamp::Skip
    } else {
        SessionStateStamp::Run
    };
    crate::admit_read_request(state, module_id, route, &mut envelope, stamp)?;
    if op == WatchOp::WorkGraph {
        if let Some(refusal) = crate::manager_app_read_refusal(op.read_method(), route) {
            return Err(refusal);
        }
    }
    Ok(envelope.params)
}
