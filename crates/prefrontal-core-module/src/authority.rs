use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::task_lifecycle::work_service_launch::RETRY_NOT_OWNER;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_module::agent_registry_ops::RegistryCaller;
use prefrontal_core_module::forwarding_provider::system_text::{
    check_head_agent, check_scope, GateCodes, ScopeGate, TextRoute,
};
use prefrontal_core_store::session_scope::{SessionScopeKind, SessionScopeRow};
use prefrontal_core_store::WorkControlTarget;
use serde_json::Value;
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    ErrorBody,
};

use super::{
    operations::Op, operator_app_authority::operator_route, session_state_carriers, CoreState,
    RouteContext, RouteSurface,
};

// The request handler validates the live scope before calling registry dispatch.
pub(super) fn registry_caller(route: Option<&RouteContext>) -> RegistryCaller {
    if operator_route(route) {
        return RegistryCaller::Operator;
    }
    route
        .and_then(|route| route.scope.as_ref())
        .filter(|scope| scope.kind == ScopeKind::Head)
        .and_then(|scope| scope.attributes.agent_id.clone())
        .map_or(RegistryCaller::Unauthenticated, RegistryCaller::ScopedAgent)
}

/// The scope row when it is a worker's that has no task, such as a sidekick
/// session's. A route opened before the scope moved to a new epoch belongs to
/// an earlier run of the session. It must not borrow the access of the run that
/// holds the scope now, so it is refused.
pub(super) fn current_taskless_worker<'a>(
    row: Option<&'a SessionScopeRow>,
    stamp: &ScopeStamp,
) -> Result<Option<&'a SessionScopeRow>, ErrorBody> {
    let row = row.filter(|row| row.kind == SessionScopeKind::Worker && row.task_id.is_none());
    match row {
        Some(row) if row.scope_epoch != stamp.scope_epoch => Err(ErrorBody::new(
            "session_scope_epoch_mismatch",
            format!(
                "the route was opened at epoch {} of scope {}; its epoch is {}",
                stamp.scope_epoch, stamp.scope_ref, row.scope_epoch
            ),
        )),
        row => Ok(row),
    }
}

pub(super) fn manager_task<'a>(method: &str, params: &'a Value) -> Option<WorkControlTarget<'a>> {
    if !matches!(
        method,
        "manager.cancel" | "manager.discard" | "manager.resume"
    ) {
        return None;
    }
    let id = params["backgroundTaskId"].as_str()?;
    id.starts_with("bg_").then_some(WorkControlTarget::Task(id))
}

pub(super) fn require_work_owner(
    state: &CoreState,
    route: Option<&RouteContext>,
    target: WorkControlTarget<'_>,
) -> Result<WorkActor, ErrorBody> {
    if operator_route(route) {
        return Ok(WorkActor::Operator);
    }
    let denied = || {
        ErrorBody::new(
            "not_work_owner",
            "only the operator, the head that launched this work, or the owner of its campaign can change it",
        )
    };
    let Some(route) = route else {
        return Err(denied());
    };
    let Some(stamp) = route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == ScopeKind::Head)
    else {
        return Err(denied());
    };
    const CODES: GateCodes = GateCodes {
        scope_required: "not_work_owner",
        scope_not_owned: "not_work_owner",
        scope_epoch_mismatch: "not_work_owner",
        agent_required: "not_work_owner",
        agent_mismatch: "not_work_owner",
        carrier_not_permitted: "not_work_owner",
    };
    let lookup = |reference: &str| {
        state
            .store
            .session_scope_for_ref(reference)
            .map_err(|error| error.to_string())
    };
    let (row, stamp) = check_scope(
        &ScopeGate {
            route: TextRoute {
                carrier: route.carrier.as_ref(),
                stamp: Some(stamp),
            },
            core_module_id: prefrontal_core::MODULE_ID,
            scope: &lookup,
            rendering_carriers: &session_state_carriers,
        },
        &CODES,
    )
    .map_err(|error| {
        if error.code == "not_work_owner" {
            denied()
        } else {
            error
        }
    })?;
    let agent = check_head_agent(&row, stamp, &CODES).map_err(|_| denied())?;
    if state
        .store
        .can_control_work(&agent, target)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?
    {
        let prefix = format!("{}:", row.harness.as_str());
        let session = row
            .bound_session
            .map(|session| session.strip_prefix(&prefix).unwrap_or(&session).to_owned());
        Ok(WorkActor::Head { agent, session })
    } else {
        Err(denied())
    }
}

/// A retry cancels the item's waiting worker, and the new worker reports to the
/// caller. So only the item's owner may start one, whatever else the call carries.
/// The refusal is the one that a retry of a queued worker already gives.
pub(super) fn require_retry_owner(
    state: &CoreState,
    route: &RouteContext,
    item: &str,
) -> Result<(), ErrorBody> {
    match require_work_owner(state, Some(route), WorkControlTarget::Item(item)) {
        Ok(_) => Ok(()),
        Err(error) if error.code == "not_work_owner" => {
            let refusal = ManagerOpError::invalid(RETRY_NOT_OWNER);
            Err(ErrorBody::new(refusal.code, refusal.message))
        }
        Err(error) => Err(error),
    }
}

/// Whether the caller may read a consult or a campaign by its id. Rooms, messages
/// and log lines carry such ids, so knowing one proves nothing: the consult must
/// come from the caller's project, by its folder or its project id, or belong to
/// the caller. An id without a consult counts as unreadable, so that the reply
/// doesn't tell whether another project has it.
pub(super) fn can_read_consult(
    state: &CoreState,
    route: &RouteContext,
    id: &str,
) -> Result<bool, ErrorBody> {
    let store_error = |error: String| ErrorBody::new("store_error", error);
    let Some(consult) = ConsultStore::get_consult(state.store.as_ref(), id)
        .map_err(|error| store_error(error.to_string()))?
    else {
        return Ok(false);
    };
    let caller = route.caller_project_from_stamp_or_unstamped_route();
    if caller.folder.is_some_and(|folder| {
        prefrontal_core::directory_key(&folder.to_string_lossy()) == consult.caller_directory
    }) {
        return Ok(true);
    }
    if let Some(project) = caller.project_id {
        let consult_project = state
            .store
            .consult_caller_project_id(id)
            .map_err(|error| store_error(error.to_string()))?;
        if consult_project.as_deref() == Some(project) {
            return Ok(true);
        }
    }
    match require_work_owner(state, Some(route), WorkControlTarget::Campaign(id)) {
        Ok(_) => Ok(true),
        Err(error) if error.code == "not_work_owner" => Ok(false),
        Err(error) => Err(error),
    }
}

#[derive(Debug)]
pub(super) enum WorkActor {
    Operator,
    Head {
        agent: String,
        session: Option<String>,
    },
}

pub(super) async fn dispatch_manager(
    state: &CoreState,
    route: Option<&RouteContext>,
    op: Op,
    params: Value,
    actor: Option<WorkActor>,
) -> Result<Value, prefrontal_core_module::op_error::ManagerOpError> {
    if op == Op::AttributionRead {
        let principal = route
            .filter(|route| route.surface == RouteSurface::Management && route.scope.is_none())
            .and_then(|route| route.carrier.as_ref());
        return state.manager.attribution_read(params, principal);
    }
    if op == Op::WorkerDescribe {
        let principal = route
            .filter(|route| route.surface == RouteSurface::Management)
            .and_then(|route| route.carrier.as_ref());
        return state.manager.dispatch_worker_describe(principal, params);
    }
    let method = op.row().name;
    if let Some(actor) = actor.filter(|_| op == Op::ManagerResume) {
        let id = params["backgroundTaskId"]
            .as_str()
            .expect("admitted worker id");
        if let Ok(Some(task)) = state.store.get_task(id) {
            match actor {
                WorkActor::Operator => {
                    tracing::info!(%method, task_id = id, actor = "operator", "operator controls a worker; notices still go to its launching head")
                }
                WorkActor::Head { agent, session } => {
                    let role = match state.store.is_task_launcher(&agent, id) {
                        Ok(true) if task.parent_session_id == session => None,
                        Ok(true) => Some("launching head"),
                        Ok(false) => Some("campaign owner"),
                        Err(_) => Some("head"),
                    };
                    if let Some(role) = role {
                        tracing::info!(%method, task_id = id, actor = %agent, %role, "a head other than the worker's launching session controls it; notices still go to the launching session");
                    }
                }
            }
        }
        return state.manager.resume_admitted_worker(params).await;
    }
    prefrontal_base::heap_future::heap_future(|| {
        crate::management_request::manager::serve(
            &state.manager,
            route.and_then(|route| route.scope.as_ref()),
            op,
            params,
        )
    })
    .await
    .unwrap_or_else(|| Err(ManagerOpError::unknown(method)))
}

pub(super) fn tool_mutation<'a>(op: Op, params: &'a Value) -> Option<WorkControlTarget<'a>> {
    use Op::*;
    let classify = |id: &'a str| {
        if id.starts_with("bg_") {
            WorkControlTarget::Task(id)
        } else if id.starts_with("ct_") {
            WorkControlTarget::Campaign(id)
        } else {
            WorkControlTarget::Item(id)
        }
    };
    match op {
        ManagerCancel | ManagerDiscard => params["backgroundTaskId"].as_str().map(classify),
        WorkSettle | WorkRestamp | WorkRescore => params["id"].as_str().map(classify),
        WorkCancelCampaignItem => params["itemID"].as_str().map(WorkControlTarget::Item),
        WorkStampMerged => params["itemId"].as_str().map(WorkControlTarget::Item),
        WorkIntegrate => params["id"].as_str().map(WorkControlTarget::Campaign),
        WorkSetStatus if params["unexecutedOnly"] == true => {
            params["id"].as_str().map(WorkControlTarget::Item)
        }
        AthenaCancel | AthenaCancelView | AthenaPause | AthenaResume => params["consultId"]
            .as_str()
            .map(WorkControlTarget::Campaign),
        _ => None,
    }
}
