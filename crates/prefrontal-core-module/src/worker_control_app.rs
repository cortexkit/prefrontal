use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::worker_control::{Action, Refusal};
use prefrontal_base::worktree::task_checkout::{cancel_loss, parse_worktree};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::{
    error_outcome, result_outcome, HandlerOutcome, ManagerRuntime, RouteContext, RouteSurface,
};

const CONTROL: &str = "worker.control";
const CONTROL_STATE: &str = "worker.control_state";

pub(super) fn operations() -> [ManagementOperation; 2] {
    [
        (CONTROL, ManagementOperationKind::Mutate),
        (CONTROL_STATE, ManagementOperationKind::Query),
    ]
    .map(|(name, kind)| ManagementOperation {
        name: name.into(),
        kind,
        description: None,
    })
}

pub(super) fn handles(method: &str) -> bool {
    matches!(method, CONTROL | CONTROL_STATE)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Control {
    worker: String,
    action: Action,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    worker: String,
}

pub(crate) fn admitted(route: Option<&RouteContext>) -> bool {
    let route =
        route.filter(|route| route.surface == RouteSurface::Management && route.scope.is_none());
    crate::operator_app_authority::operator_route(route)
        && crate::operator_app_authority::operator_app(route)
}

pub(super) async fn serve(
    manager: &Arc<ManagerRuntime>,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    if !admitted(route) {
        return error_outcome(
            "operator_carrier_required",
            "Workers can be paused, resumed and cancelled only from Alfonso, on this computer or on a paired device.",
        );
    }
    match perform(manager, method, params).await {
        Ok(reply) => result_outcome(reply),
        Err(refusal) => refusal_outcome(refusal),
    }
}

async fn perform(
    manager: &Arc<ManagerRuntime>,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let (worker, action) = if method == CONTROL {
        let Control { worker, action } =
            serde_json::from_value(params).map_err(|_| Refusal::InvalidParams)?;
        (worker, Some(action))
    } else {
        let Read { worker } = serde_json::from_value(params).map_err(|_| Refusal::InvalidParams)?;
        (worker, None)
    };
    if !worker
        .strip_prefix("bg_")
        .is_some_and(|id| !id.is_empty() && !id.chars().any(char::is_whitespace))
    {
        return Err(Refusal::InvalidParams);
    }
    let checkout_busy = manager
        .worktree_ops_in_flight
        .lock()
        .unwrap()
        .contains_key(&worker);
    let control = manager
        .work
        .operator_control_state(&worker, checkout_busy)?;
    if let Some(action) = action {
        let state = manager
            .work
            .operator_control(
                manager.work_context(),
                manager.owned_work_context(),
                control,
                action,
            )
            .await?;
        return Ok(json!({"worker":worker,"state":state}));
    }
    let actions = control.actions();
    let mut reply = json!({"worker":worker,"state":control.state,"actions":actions});
    if let Some(by) = control.paused_by {
        reply["paused_by"] = json!(by);
    }
    if let Some(refusal) = control.refusal() {
        let (code, message) = refusal_words(refusal);
        reply["refusal"] = json!({"code":code,"message":message});
    }
    if actions.contains(&Action::Cancel) {
        if let Some(worktree) = parse_worktree(&control.task) {
            let probe = tokio::task::spawn_blocking(move || cancel_loss(&worktree));
            if let Ok(Ok(Some(loss))) = tokio::time::timeout(Duration::from_secs(5), probe).await {
                reply["cancel_loses"] = json!(loss);
            }
        }
    }
    Ok(reply)
}

fn refusal_words(refusal: Refusal) -> (&'static str, &'static str) {
    match refusal {
        Refusal::NotFound => ("worker_not_found", "This worker isn't on this computer."),
        Refusal::Finished => (
            "worker_finished",
            "This worker has already ended.",
        ),
        Refusal::Unsupported => (
            "pause_unsupported",
            "This kind of worker can't be paused. You can let it finish or cancel it.",
        ),
        Refusal::InvalidParams => (
            "invalid_params",
            "Give `worker` (a bg_ id) and, for worker.control, `action`: pause, resume or cancel. No other members.",
        ),
        Refusal::CampaignHeld => (
            "campaign_worker",
            "The plan that this worker belongs to is paused. The worker goes on when its Fonso resumes the plan.",
        ),
        Refusal::CampaignWorker => (
            "campaign_worker",
            "This worker is one step of a larger plan. Its Fonso can pause or stop the whole plan.",
        ),
        Refusal::Parked => (
            "worker_busy",
            "Only its Fonso can start this worker again. Ask it in its chat.",
        ),
        Refusal::Busy => (
            "worker_busy",
            "This worker is in the middle of another change. Try again in a moment.",
        ),
    }
}

fn refusal_outcome(refusal: Refusal) -> HandlerOutcome {
    let (code, message) = refusal_words(refusal);
    if refusal == Refusal::Busy {
        return HandlerOutcome::ErrorWithDetail {
            code: code.into(),
            message: message.into(),
            detail: json!({"retry_after_ms":1000}),
        };
    }
    error_outcome(code, message)
}

#[cfg(test)]
#[path = "worker_control_app/tests.rs"]
mod tests;
