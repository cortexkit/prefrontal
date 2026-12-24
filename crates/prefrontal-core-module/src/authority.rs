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
    operator_app_authority::operator_route, session_state_carriers, CoreState, RouteContext,
    RouteSurface,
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
        "manager.cancel"
            | "manager.discard"
            | "manager.finalize"
            | "manager.prompt"
            | "manager.pause"
            | "manager.resume"
            | "manager.get_task"
            | "manager.get_result"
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
    method: &str,
    params: Value,
    actor: Option<WorkActor>,
) -> Result<Value, prefrontal_core_module::op_error::ManagerOpError> {
    if method == "attribution.read" {
        let principal = route
            .filter(|route| route.surface == RouteSurface::Management && route.scope.is_none())
            .and_then(|route| route.carrier.as_ref());
        return state.manager.attribution_read(params, principal);
    }
    if method == prefrontal_base::worker_describe::OP {
        let principal = route
            .filter(|route| route.surface == RouteSurface::Management)
            .and_then(|route| route.carrier.as_ref());
        return state.manager.dispatch_worker_describe(principal, params);
    }
    if let Some(actor) = actor.filter(|_| uses_worker_control_admission(method)) {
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
        return state
            .manager
            .dispatch_admitted_worker_control(method, params)
            .await;
    }
    state
        .manager
        .dispatch_with_scope(route.and_then(|route| route.scope.as_ref()), method, params)
        .await
}

fn uses_worker_control_admission(method: &str) -> bool {
    matches!(
        method,
        "manager.pause" | "manager.resume" | "manager.prompt"
    )
}

pub(super) fn tool_mutation<'a>(method: &str, params: &'a Value) -> Option<WorkControlTarget<'a>> {
    let classify = |id: &'a str| {
        if id.starts_with("bg_") {
            WorkControlTarget::Task(id)
        } else if id.starts_with("ct_") {
            WorkControlTarget::Campaign(id)
        } else {
            WorkControlTarget::Item(id)
        }
    };
    match method {
        "manager.cancel" | "manager.discard" | "manager.finalize" => {
            params["backgroundTaskId"].as_str().map(classify)
        }
        "work.settle" | "work.restamp" | "work.rescore" => params["id"].as_str().map(classify),
        "work.cancel_campaign_item" => params["itemID"].as_str().map(WorkControlTarget::Item),
        "work.set_status" if params["unexecutedOnly"] == true => {
            params["id"].as_str().map(WorkControlTarget::Item)
        }
        "athena.cancel" | "athena.cancel_view" | "athena.pause" | "athena.resume" => params
            ["consultId"]
            .as_str()
            .map(WorkControlTarget::Campaign),
        _ => None,
    }
}
