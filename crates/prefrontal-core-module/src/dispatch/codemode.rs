use serde_json::Value;
use subc_protocol::ErrorBody;

use crate::codemode_head_runtime::{gather_op, op_with_attestation};
use crate::operations::Op;
use crate::work_tool_runtime::ask_wake::ObservedAskWake;
use crate::{finish_spec_refire, CoreState, RouteContext};

/// Call an operation for a runner-hosted head or a codemode program, including
/// internal operations the management surface doesn't publish.
pub(crate) async fn core_op(
    state: &CoreState,
    route: &RouteContext,
    op: Op,
    params: Value,
) -> Result<Value, ErrorBody> {
    core_op_with_observed_ask(state, route, op, params, None).await
}

pub(crate) async fn core_op_with_observed_ask(
    state: &CoreState,
    route: &RouteContext,
    op: Op,
    params: Value,
    observed: Option<&ObservedAskWake>,
) -> Result<Value, ErrorBody> {
    use Op::*;

    let method = op.row().name;
    if op == WorkScoreReport {
        if let Some(refusal) = crate::operator_app_authority::score_report_refusal(Some(route)) {
            return Err(refusal);
        }
    }
    if let Some(target) = crate::authority::tool_mutation(op, &params) {
        crate::authority::require_work_owner(state, Some(route), target)?;
    }
    let mut result = match op {
        GatherWaitStatus | GatherCancel => gather_op(state, Some(route), method, params),
        AskGetActiveForTask
        | AskPersistAnswer
        | AskPromptCampaign
        | AskAppendContext
        | AskUpdateUserAsk
        | AskSupervisorAnswer
        | AskSupervisorEscalate
        | AskRender
        | RoomsRsvp
        | RoomsEnter
        | RoomsPollOpen
        | RoomsPollVote
        | RoomsPollClose
        | RoomsGrantStage
        | RoomsReleaseStage
        | RoomsAgendaAdvance
        | RoomsTool
        | RoomsWaitStep
        | PeerListPeers
        | PeerListInbox
        | PeerCountInbox
        | PeerGetInboxMessage
        | PeerMarkRead
        | PeerDiscardMessage
        | PeerRender
        | WorkCampaignView
        | WorkCancelCampaignItem
        | WorkCreate
        | WorkExecutions
        | WorkGet
        | WorkRearmSlice
        | WorkRenderPrompt
        | WorkRenderWait
        | WorkSetStatus
        | WorkStampMerged => op_with_attestation(state, route, op, params, &[], observed).await,
        _ => prefrontal_base::heap_future::heap_future(|| {
            crate::management_request::manager::serve(
                &state.manager,
                route.scope.as_ref(),
                op,
                params,
            )
        })
        .await
        .unwrap_or_else(|| Err(prefrontal_base::op_error::ManagerOpError::unknown(method)))
        .map_err(|e| ErrorBody::new(e.code, e.message)),
    };
    if op == AskPromptCampaign {
        if let Ok(value) = result {
            result = Ok(finish_spec_refire(&state.manager, value).await);
        }
    }
    if method.starts_with("work.") {
        if let Ok(value) = &result {
            prefrontal_core_module::forwarding_provider::tool_display::note_work(value);
        }
    }
    result
}
